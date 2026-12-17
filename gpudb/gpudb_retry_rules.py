# ---------------------------------------------------------------------------
# gpudb_retry_rules.py - Which failed requests the GPUdb client sends again to
# the same server, and which it fails over or reports.
#
# Copyright (c) 2026 Kinetica DB Inc.
# ---------------------------------------------------------------------------
"""The rules for re-sending a request to the same server.

A request can fail before the server answers it, or be answered with an error.
For each such failure this module says what the client does next:  send the
request again, send it again after a wait, fail over to another cluster, or
report the failure to the caller.  Nothing here sends a request or counts a
re-send; :meth:`GPUdb.send_with_retries <gpudb.GPUdb>` does that, against the
one budget a :class:`RequestRetries` carries.

Two questions decide every case:

* **Can the server have acted on the request?**  A request that never reached
  the server, or reached it only in part, cannot have been applied, and is sent
  again.  A request written in full and then lost -- its response timed out, or
  its connection closed -- may have been applied; a second copy could apply it
  twice, so it is sent again only where that is harmless (a *repeatable*
  request:  a read, or a batch into a table with a primary key).

* **What did the server say?**  The reply's message is read before its status,
  because one status carries different conditions:  a ``503`` can mean the
  server is offline, which a re-send cannot change, or busy, which it may.
"""

import enum
import re
import ssl

import requests
import urllib3


# ---------------------------------------------------------------------------
#                               The verdicts
# ---------------------------------------------------------------------------

class Resend( enum.Enum ):
    """Whether a request that failed may be sent again to the same server."""

    # Nothing reached the server, or the server refused the request before
    # handling it:  a second copy cannot apply anything twice
    ALWAYS = "always"

    # As ALWAYS, but the condition takes seconds to clear, so wait first; see
    # resend_wait_seconds()
    AFTER_WAIT = "after_wait"

    # The server may have applied the request:  send it again only if a second
    # copy is harmless
    IF_REPEATABLE = "if_repeatable"

    # Another attempt gives the same answer
    NEVER = "never"
# end class Resend


class Reply( enum.Enum ):
    """What an error reply from the server calls for."""

    # The server could not take the request at that moment:  send it again,
    # then fail over
    RESEND = "resend"

    # The rank is rebuilding its HA client:  send it again after a wait, then
    # fail over
    RANK_NOT_READY = "rank_not_ready"

    # The server reports its own state:  fail over at once
    FAIL_OVER = "fail_over"

    # A rank failed while handling the request, and others may have stored
    # their part:  fail over, sending it again first only if repeatable
    RANK_FAILURE = "rank_failure"

    # Another attempt, or another cluster, gives the same answer:  the caller's
    REPORT = "report"
# end class Reply


# ---------------------------------------------------------------------------
#                       What the server's replies say
# ---------------------------------------------------------------------------

# The message of a reply to a record whose primary key is already in the table
PRIMARY_KEY_COLLISION_MESSAGE = "Primary Key already exists"

# The server's own state, by the message of its reply.  A second copy of the
# request meets the same state.
_SERVER_STATE_MESSAGES = (
    "Kinetica is exiting",
    "System shutting down",
    "Kinetica is offline",
    "Kinetica is starting up",
    "Kinetica is currently unable to process this message",   # a rank is down
    "Kinetica is restricted to admin users only",
    "system-limited-fatal",
    "Unavailable: Draining HA queue",
    "Query planner is not running",
)

# The server's own state, by the reason phrase of a 503.  "migrating" and
# "irrecoverable" carry the endpoint's own message, so only the phrase tells.
_SERVER_STATE_REASONS = frozenset( (
    "exiting",
    "offline",
    "starting",
    "rank down",
    "admin only",
    "system limited",
    "migrating",
    "irrecoverable",
) )

# The request reached a host manager that is not the head node's
_HEAD_HOST_MANAGER_ONLY_MESSAGE = "only accessible from head host manager"

# A rank failed while the request was being handled
_RANK_FAILURE_MESSAGE = re.compile( r"Rank \d+ non-responsive"
                                    r"|Failed to send insert request to other rank"
                                    r"|failed to process MH insert redirect" )
_RANK_FAILURE_REASON = "network error"

# A rank whose HA client is being rebuilt, after its cluster came back online.
# The whole message, not its "[HA] Unavailable" prefix, which "Draining HA
# queue" shares and which is a server state.
_RANK_NOT_READY_MESSAGE = re.compile( r"Unavailable: (?:Producer not available|Consumer not created)" )

# The wait before a request refused by a rank that is not ready is sent again
FIRST_RESEND_WAIT_SECONDS = 1.0
MAX_RESEND_WAIT_SECONDS   = 8.0

# Endpoints that read and change nothing, and take no option that makes them
# costly to answer:  re-sent whoever sends them
_REPEATABLE_ENDPOINTS = (
    "/show/files",
    "/show/directories",
)

_HTTP_INTERNAL_ERROR  = 500
_HTTP_BAD_GATEWAY     = 502
_HTTP_UNAVAILABLE     = 503
_HTTP_GATEWAY_TIMEOUT = 504


def of_reply( http_status, reason_phrase, message ):
    """What an error reply calls for, deciding by its message before its
    status.

    Parameters:
        http_status (int)
            The reply's HTTP status.

        reason_phrase (str)
            The reply's reason phrase; may be None.

        message (str)
            The message in the reply's body, decoded from whichever encoding
            the reply uses; None if the body carries none.

    Returns:
        A :class:`Reply`.
    """
    if message and _RANK_NOT_READY_MESSAGE.search( message ):
        return Reply.RANK_NOT_READY

    if _is_server_state( http_status, reason_phrase, message ):
        return Reply.FAIL_OVER

    if message and (_HEAD_HOST_MANAGER_ONLY_MESSAGE in message):
        return Reply.REPORT

    if _is_rank_failure( http_status, reason_phrase, message ):
        return Reply.RANK_FAILURE

    # A gateway or server that could not take the request at that moment.
    #
    # This accepts a hazard for a 504, and for a 502 from a gateway,
    # knowingly:  the gateway may have forwarded the request, and the server
    # applied it, before giving up, and the client cannot tell that from a
    # request that was never forwarded.  Both are sent again for every
    # request, repeatable or not, because sending them once would fail
    # requests that a re-send gets through.  Narrowing this to repeatable
    # requests would be a change of rule, not a fix.
    if http_status in (_HTTP_BAD_GATEWAY, _HTTP_UNAVAILABLE, _HTTP_GATEWAY_TIMEOUT):
        return Reply.RESEND

    if http_status == _HTTP_INTERNAL_ERROR:
        return Reply.FAIL_OVER

    return Reply.REPORT
# end of_reply


def resend_of_reply( reply ):
    """The :class:`Resend` a :class:`Reply` stands for; None for a reply that
    is reported to the caller, which is not a failure of the server.
    """
    return _RESEND_OF_REPLY.get( reply )
# end resend_of_reply

_RESEND_OF_REPLY = {
    Reply.RESEND         : Resend.ALWAYS,
    Reply.RANK_NOT_READY : Resend.AFTER_WAIT,
    Reply.FAIL_OVER      : Resend.NEVER,
    Reply.RANK_FAILURE   : Resend.IF_REPEATABLE,
}


def resend_wait_seconds( waits_so_far ):
    """How long to wait before sending again a request that a rank which is
    not ready refused:  one second before the first re-send, twice as long
    before each after it, and at most eight seconds.

    Parameters:
        waits_so_far (int)
            How many times this request has already waited.
    """
    wait = FIRST_RESEND_WAIT_SECONDS * ( 2 ** min( max( waits_so_far, 0 ), 30 ) )
    return min( wait, MAX_RESEND_WAIT_SECONDS )
# end resend_wait_seconds


def is_repeatable_endpoint( endpoint ):
    """Whether a request to the endpoint is sent again after a failure that
    leaves the first copy's outcome unknown, whoever sends it.

    Parameters:
        endpoint (str)
            The endpoint, or a URL ending in it; a query string is ignored.
    """
    if not endpoint:
        return False
    path = str( endpoint ).split( "?", 1 )[ 0 ]
    return path.endswith( _REPEATABLE_ENDPOINTS )
# end is_repeatable_endpoint


def is_primary_key_collision( message ):
    """Whether the message reports a record whose primary key is already in
    the table.
    """
    return bool( message ) and (PRIMARY_KEY_COLLISION_MESSAGE in message)
# end is_primary_key_collision


def _is_server_state( http_status, reason_phrase, message ):
    if message and any( state in message for state in _SERVER_STATE_MESSAGES ):
        return True
    return ( (http_status == _HTTP_UNAVAILABLE)
             and bool( reason_phrase )
             and (reason_phrase.strip().lower() in _SERVER_STATE_REASONS) )
# end _is_server_state


def _is_rank_failure( http_status, reason_phrase, message ):
    if message and _RANK_FAILURE_MESSAGE.search( message ):
        return True
    return ( (http_status == _HTTP_UNAVAILABLE)
             and bool( reason_phrase )
             and (reason_phrase.strip().lower() == _RANK_FAILURE_REASON) )
# end _is_rank_failure


# ---------------------------------------------------------------------------
#                  Failures before a complete reply arrives
# ---------------------------------------------------------------------------

# A TLS handshake the server closed or reset, by the text of the failure, for
# where its class does not say
_HANDSHAKE_CUT_OFF_MESSAGE = re.compile(
    r"EOF occurred in violation of protocol|unexpected[ _]eof|connection reset"
    r"|broken pipe|closed by (?:the )?(?:remote host|peer)|peer shut down|terminated the handshake",
    re.IGNORECASE )

# A connection that could not be made:  nothing reached the server
_CONNECT_FAILURES = (
    requests.exceptions.ConnectTimeout,
    urllib3.exceptions.NewConnectionError,
    urllib3.exceptions.ConnectTimeoutError,
) + ( (urllib3.exceptions.NameResolutionError,)
      if hasattr( urllib3.exceptions, "NameResolutionError" ) else () )

# A connection that failed, at whatever point
_CONNECTION_FAILURES = (
    requests.exceptions.ConnectionError,
    requests.exceptions.Timeout,
    requests.exceptions.ChunkedEncodingError,   # lost while the reply was read
    urllib3.exceptions.ProtocolError,
    urllib3.exceptions.TimeoutError,
    ConnectionError,                            # reset, aborted, refused, broken pipe
    TimeoutError,
)

_TLS_FAILURES = (
    ssl.SSLError,
    requests.exceptions.SSLError,
    urllib3.exceptions.SSLError,
)


def _causes( failure, with_context = True ):
    """The failure and everything it was raised from or wraps, outermost
    first.  The HTTP library wraps a failure several deep, as an argument or a
    `reason` as often as a cause.

    With `with_context` False, what a failure was merely raised during is
    left out:  that reaches back to whatever the thread was handling at the
    time, which can be the failure of an earlier request.
    """
    seen    = set()
    pending = [ failure ]
    while pending:
        cause = pending.pop( 0 )
        if (not isinstance( cause, BaseException )) or (id( cause ) in seen):
            continue
        seen.add( id( cause ) )
        yield cause

        pending.append( cause.__cause__ )
        if with_context:
            pending.append( cause.__context__ )
        pending.append( getattr( cause, "reason", None ) )
        pending.extend( arg for arg in cause.args if isinstance( arg, BaseException ) )
# end _causes


def is_tls_failure( failure ):
    """Whether the failure is a TLS one, of either kind; see
    :func:`is_handshake_cut_off`.
    """
    return any( isinstance( cause, _TLS_FAILURES ) for cause in _causes( failure ) )
# end is_tls_failure


def is_handshake_cut_off( failure ):
    """Whether a TLS failure is a handshake the server closed or reset, and
    not a certificate, trust or protocol problem.

    The two arrive as one class of exception and call for opposite handling.
    A certificate the client does not trust, or a hostname the certificate
    does not name, fails the same way on every attempt and on every cluster,
    so it is the caller's to fix.  A server that drops the connection during
    the handshake has refused a connection, not a certificate -- its HTTP
    front end is restarting or shedding load -- and nothing of the request
    was written.
    """
    causes = list( _causes( failure ) )
    if any( isinstance( cause, ssl.SSLCertVerificationError ) for cause in causes ):
        return False

    for cause in causes:
        if isinstance( cause, (ssl.SSLEOFError, ssl.SSLZeroReturnError, ConnectionError, EOFError) ):
            return True
        if _HANDSHAKE_CUT_OFF_MESSAGE.search( str( cause ) ):
            return True
    return False
# end is_handshake_cut_off


def is_before_handshake_end( failure ):
    """Whether the failure arose while a TLS handshake was under way, by
    where it was raised:  nothing of the request is written before the
    handshake ends.  The transport reports a connection dropped during the
    handshake and one dropped after the request went out as the same error;
    a request with a body keeps the record itself (see
    gpudb_http.RequestBody), and one without has only this to go by.

    Only what the failure wraps or was raised from is looked at, not what
    it was raised during:  a caller that sends a request while handling the
    failure of another has that earlier failure, and its handshake, in the
    context of the new one.
    """
    for cause in _causes( failure, with_context = False ):
        traceback = cause.__traceback__
        while traceback is not None:
            if traceback.tb_frame.f_code.co_name == "do_handshake":
                return True
            traceback = traceback.tb_next
    return False
# end is_before_handshake_end


def is_connect_failure( failure ):
    """Whether the failure is a connection that could not be made:  refused,
    unreachable, its host not resolved, the connect timed out, or a TLS
    handshake the server cut off.
    """
    if is_tls_failure( failure ):
        return is_handshake_cut_off( failure )
    return any( isinstance( cause, _CONNECT_FAILURES + (ConnectionRefusedError,) )
                for cause in _causes( failure ) )
# end is_connect_failure


def is_connection_failure( failure ):
    """Whether the failure is of the connection -- at any point, from making
    it to reading the reply -- and not a certificate problem or an error of
    the client's own.
    """
    if is_tls_failure( failure ):
        return is_handshake_cut_off( failure )
    return any( isinstance( cause, _CONNECTION_FAILURES ) for cause in _causes( failure ) )
# end is_connection_failure


def of_send_failure( failure, written_in_full ):
    """Whether a request that failed with no complete reply may be sent again.

    Parameters:
        failure (Exception)
            What sending the request, or reading its reply, raised.

        written_in_full (bool)
            Whether the whole request had been written to the connection when
            it failed.  If not, the server holds at most an incomplete request
            and cannot have acted on it.  None if that is not known, as for a
            request without a body; such a request is then taken as not
            written where the failure arose during the TLS handshake, which
            comes before anything is written, and as written otherwise.

    Returns:
        A :class:`Resend`:  ALWAYS for a connection that could not be made or
        was lost before the request was written in full; IF_REPEATABLE for one
        lost after that, while waiting for the reply or reading it; NEVER for
        anything else, a certificate failure included.
    """
    if not is_connection_failure( failure ):
        return Resend.NEVER

    if (written_in_full is None) and is_before_handshake_end( failure ):
        written_in_full = False

    if is_tls_failure( failure ):
        # A TLS failure that is not a certificate's is the server dropping
        # the connection, which its class does not place:  in the handshake,
        # nothing was written; after the request was written in full, it is
        # a connection lost while the reply was awaited.  Where that is not
        # known, the safe side is to take it that it was written, as below
        return Resend.ALWAYS if (written_in_full is False) else Resend.IF_REPEATABLE

    if is_connect_failure( failure ) or (written_in_full is False):
        return Resend.ALWAYS

    # Written in full; or not known to be, when the safe side is to take it
    # that it was
    return Resend.IF_REPEATABLE
# end of_send_failure


# ---------------------------------------------------------------------------
#                        One request's retry budget
# ---------------------------------------------------------------------------

class RequestRetries( object ):
    """How often one request may be sent again to the same server, whether a
    second copy of it is harmless, and what its re-sends left behind.

    Every re-send of the request draws on the one budget, whatever failure
    caused it.
    """

    # Stands for the connection's own budget
    CONNECTION_BUDGET = -1

    def __init__( self, max_retries = CONNECTION_BUDGET, repeatable = False ):
        """
        Parameters:
            max_retries (int)
                How many times the request may be sent again;
                CONNECTION_BUDGET for the connection's `max_retries`.

            repeatable (bool)
                Whether a second copy of the request is harmless, so that it
                may be sent again after a failure that leaves the first
                copy's outcome unknown.
        """
        self.max_retries = max_retries
        self.repeatable  = bool( repeatable )
        self.resends     = 0
        self.uncertain_failure = None
    # end __init__

    def budget( self, connection_max_retries ):
        """The number of re-sends allowed, given the connection's own."""
        if self.max_retries == RequestRetries.CONNECTION_BUDGET:
            return connection_max_retries
        return self.max_retries
    # end budget

    def note_resent_after_uncertain_failure( self, failure ):
        """Records that the request was sent again after a failure that left
        the first copy's outcome unknown, so that what the second copy reports
        can be read in that light:  a primary key collision may be with the
        first copy's own record.
        """
        self.uncertain_failure = str( failure )
    # end note_resent_after_uncertain_failure
# end class RequestRetries
