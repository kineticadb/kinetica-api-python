###############################################################################
#
# gpudb_multihead_io.py
#
# Python API file for inserting multiple records into GPUdb via one or more
# nodes/heads.
#
# Copyright (c) 2016 GIS Federal
#
###############################################################################

from __future__ import print_function


import inspect
import sys
import traceback
import zlib
from urllib.parse import urlencode
from typing import Union, Optional, Dict, Tuple


try:                   # Installed
    from gpudb.gpudb import GPUdb, GPUdbRecord, GPUdbRecordType, GPUdbRecordColumn, GPUdbColumnProperty, RecordType, _Util, AttrDict, _DEFAULT_COLUMN_VALUES_VERSION, _ObjectLogger
    from gpudb.gpudb import GPUdbException, GPUdbConnectionException, GPUdbExitException, GPUdbFailoverDisabledException, GPUdbHAUnavailableException, GPUdbUnauthorizedAccessException
    from gpudb.protocol import Record
    from gpudb import gpudb_address_resolution as _address_resolution
    from gpudb import gpudb_retry_rules as _retry_rules
except:                # Local
    from gpudb       import GPUdb, GPUdbRecord, GPUdbRecordType, GPUdbRecordColumn, GPUdbColumnProperty, RecordType, _Util, AttrDict, _DEFAULT_COLUMN_VALUES_VERSION, _ObjectLogger
    from gpudb       import GPUdbException, GPUdbConnectionException, GPUdbExitException, GPUdbFailoverDisabledException, GPUdbHAUnavailableException, GPUdbUnauthorizedAccessException
    from protocol import Record
    import gpudb_address_resolution as _address_resolution
    import gpudb_retry_rules as _retry_rules

try:
    from gpudb.packages.avro import schema, datafile, io
except ImportError:
    from packages.avro import schema, datafile, io

import builtins
import datetime
import functools
import json
import logging
import numbers
import random
import re
import struct
import threading
import time
import uuid
from decimal import Context, Decimal, InvalidOperation, ROUND_HALF_UP



try:
    # if this fails, use the slower pure python implementation
    import mmh3 # murmur hash
    from mmh3 import hash_bytes, hash64 # murmur hash
except:

    import os
    # The absolute path of this gpudb.py module for importing local packages
    gpudb_module_path = os.path.dirname(os.path.abspath(__file__))

    # Search for our modules first.
    if not gpudb_module_path + "/packages" in sys.path :
        sys.path.append(gpudb_module_path + "/packages")

    # pure python implementation
    try:                   # Installed
        import gpudb.packages.pymmh3 as mmh3
    except:                # Local
        import packages.pymmh3 as mmh3
# end try block


import collections



# Handle basestring in python3
long = int
basestring = str
class unicode:
    pass

# -----------------------------------------------------------------
#                            Logging
# -----------------------------------------------------------------
# -----------------------------
# Add a trace method
# -----------------------------
logging.TRACE = 9
logging.addLevelName( logging.TRACE, "TRACE" )

def trace( self, message, *args, **kws ):
    if self.isEnabledFor( logging.TRACE ):
        # Yes, logger takes its '*args' as 'args'
        self._log( logging.TRACE, message, args, **kws )
    # end if
# end def trace

logging.Logger.trace = trace

# -----------------------------------------------
# Logging utility for helper classes in this file
# -----------------------------------------------
# No handler of its own: its records go up to the 'gpudb' logger, and on to
# the application's handlers or the API's default one.  (It had a handler of
# its own and passed its records on as well, so that they were written twice
# once the application set up logging.)
mh_io_log  = logging.getLogger( "gpudb.MultiHeadIO" )


def mh_log_debug( message ):
    if not mh_io_log.isEnabledFor( logging.DEBUG ):
        # No-op if debug is not enabled.  This is important
        # because the inspect module is a time killer!
        return
    # end if

    # Get calling method's information from the stack
    stack = inspect.stack()
    # stack[1] gives the previous/calling function
    filename = stack[1][1].split("/")[-1]
    ln       = stack[1][2]
    func     = stack[1][3]

    mh_io_log.debug( "[gpudb_multihead_io::{fn}::{line}::{func}]  {msg}"
                     "".format( fn = filename,
                                func = func, line = ln,
                                msg = message ) )
# end mh_log_debug

def mh_log_warn( message ):
    mh_io_log.warning( "[gpudb_multihead_io] {}".format( message ) )
# end mh_log_warn

def mh_log_info( message ):
    mh_io_log.info( "[gpudb_multihead_io] {}".format( message ) )
# end mh_log_info

def mh_log_error( message ):
    mh_io_log.error( "[gpudb_multihead_io] {}".format( message ) )
# end mh_log_error
# ------------------------------------------------------------------------



# Some string constants used throughout the program
class C:
    """Some string constants used throughout the program."""

    # JSON dict keys
    _name   = "name"
    _type   = "type"
    _fields = "fields"
    _is_nullable = "is_nullable"

    # gpudb response status related dict keys
    _status_info = "status_info"
    _msg         = "message"
    _status      = "status"
    _error       = "ERROR"
    _ok          = "OK"

    # GPUdb /admin/show/shards response dict keys
    _shard_ranks = "rank"
    _shard_version = "version"

    # GPUdb /insert/records response constants
    _count_inserted = "count_inserted"
    _count_updated  = "count_updated"

    # GPUdb /insert/records and /get/records response common constants
    _info           = "info"
    _data_rerouted  = "data_rerouted"
    _true           = "true"

    # GPUdb /show/table response dict keys
    _table_names = "table_names"
    _table_properties   = "properties"
    _table_descriptions = "table_descriptions"
    _replicated   = "REPLICATED"
    _type_schemas  = "type_schemas"
    _pk        = "primary_key"
    _shard_key = "shard_key"
    _COLLECTION = "COLLECTION"

    # GPUdb /system/properties response dict keys
    _sys_properties    = "property_map"
    _multihead_enabled = "conf.enable_worker_http_servers"

    # Various string values
    _FALSE = "FALSE"
    _TRUE  = "TRUE"
    _False = "False"
    _True  = "True"
    _false = "false"
    _true  = "true"

# end class C


# Exception: InsertionException
# =============================
class InsertionException(Exception):
    """Handles errors during insertion of records into GPUdb.

    Carries the records that were not inserted (:meth:`get_records`) and,
    where known, the URL they were being sent to (:meth:`get_url`).

    Not a :class:`GPUdbException`, so that an ``except GPUdbException``
    clause ahead of an ``except
    InsertionException`` one, written when it was not, does not catch it
    first; catch it by name.
    """
    def __init__( self, message, records, url = None ):
        # The message alone in args, as it has always been, so that repr()
        # and args do not list every record
        super(InsertionException, self).__init__( message )

        self.message = message if isinstance( message, str ) else str( message )
        self.records = records
        self.url = url
    # end __init__

    def __reduce__( self ):
        # args holds the message alone, which the constructor cannot be
        # called with; so that it pickles (for multiprocessing, say).  A
        # record held as a C-extension Record, which does not pickle, goes
        # as the dict of its values.
        records = [ (record.as_dict() if isinstance( record, Record ) else record)
                    for record in self.records ]
        return ( self.__class__, ( self.args[0] if self.args else self.message,
                                   records, self.url ),
                 dict( self.__dict__, records = records ) )
    # end __reduce__

    def get_records( self ):
        return self.records
    # end get_records

    def get_url( self ):
        """The URL the records were being sent to, or None if not known."""
        return self.url
    # end get_url
# end class InsertionException


def _insert_errors_and_warnings( info, records, url ):
    """The record errors and the warnings that an /insert/records response
    reports in its info map, as two lists of :class:`InsertionException`.

    An "error_N" entry, which the server sends with the
    *return_individual_errors* option, is about the Nth record sent; its
    exception carries that record.  A "warning_N" entry carries none.  Errors
    are in record order.
    """
    errors = []
    warnings = []
    for key, message in (info or {}).items():
        prefix = key.lower()
        if prefix.startswith( "error_" ):
            try:
                index = int( key[ len( "error_" ): ] )
            except ValueError:
                index = None
            in_range = (index is not None) and (0 <= index < len( records ))
            record = [ records[ index ] ] if in_range else []
            errors.append( (index if in_range else len( records ),
                            InsertionException( message, record, url = url )) )
        elif prefix.startswith( "warning_" ):
            warnings.append( InsertionException( message, [], url = url ) )
    # end for

    errors.sort( key = lambda error: error[0] )
    return [ error for (_, error) in errors ], warnings
# end _insert_errors_and_warnings


def _possibly_stored( errors, warnings, records, url, uncertain_failure ):
    """Re-reads the primary key collisions a batch's response reports, for a
    batch that was sent again after a failure that left the first copy's
    outcome unknown.  The first copy may have stored those records, so they
    are reported as possibly already stored, not as rejected:  each record the
    response names, or the batch as a whole where it names none.

    Parameters:
        errors (list of InsertionException)
            The record errors of the response.

        warnings (list of InsertionException)
            The warnings of the response.

        records (list)
            The records of the batch.

        url (str)
            The URL the batch was sent to.

        uncertain_failure (str)
            The failure the batch was sent again after; None if it was not
            sent again so, and nothing is then changed.

    Returns:
        The errors and the warnings, as two lists, with the collisions taken
        out of both and reported among the warnings.
    """
    if uncertain_failure is None:
        return errors, warnings

    note = ( "may already have been stored by an earlier copy of the batch, "
             "which was re-sent after: {}".format( uncertain_failure ) )

    possibly_stored = [ InsertionException( "{}; the record {}".format( error.message, note ),
                                            error.records, url = url )
                        for error in errors
                        if _retry_rules.is_primary_key_collision( error.message ) ]
    errors = [ error for error in errors
               if not _retry_rules.is_primary_key_collision( error.message ) ]

    if any( _retry_rules.is_primary_key_collision( warning.message ) for warning in warnings ):
        warnings = [ warning for warning in warnings
                     if not _retry_rules.is_primary_key_collision( warning.message ) ]
        possibly_stored.append( InsertionException(
                "Records the server reported as already existing {}".format( note ),
                list( records ), url = url ) )

    return errors, warnings + possibly_stored
# end _possibly_stored


def _is_connection_failure( ex ):
    """Whether an exception from a request means the server could not be
    reached or answered as it went down, rather than that it refused the
    request.
    """
    return ( isinstance( ex, (GPUdbConnectionException, GPUdbExitException) )
             or (isinstance( ex, GPUdbException ) and ex.had_connection_failure()) )
# end _is_connection_failure


def _cluster_answer( gpudb, snapshot ):
    """What a cluster answered for multi-head operations, as a value to
    compare:  the URL the connection is on, the rank addresses of the
    snapshot (:class:`GPUdb.MultiHeadSnapshot`), and whether multi-head is
    usable.  A snapshot is replaced by every probe, so its identity tells a
    new probe from an old one; this tells whether the probe found anything
    different.
    """
    if snapshot is None:
        return ( str( gpudb.get_url() ), (), False )
    return ( str( gpudb.get_url() ),
             tuple( (None if (url is None) else str( url )) for url in snapshot.worker_rank_urls ),
             bool( snapshot.multihead_available ) )
# end _cluster_answer


def _operation_of( multihead_object ):
    """What an ingestor or a retriever keeps of the caller operation in
    progress on the calling thread:  its ring trip (`trip`), and the
    connection failure that kept the shard mapping from being read
    (`routing_failure`).  Made on first use, for an object that was not
    built by its constructor.
    """
    state = multihead_object.__dict__.get( "_operation" )
    if state is None:
        state = multihead_object.__dict__.setdefault( "_operation", threading.local() )
    return state
# end _operation_of


def _ring_trip_of( multihead_object ):
    """The ring trip of the caller operation in progress on the calling
    thread (see :func:`_one_ring_trip`); one begun now, where a fail-over is
    made outside any.
    """
    trip = getattr( _operation_of( multihead_object ), "trip", None )
    return trip if (trip is not None) else multihead_object.gpudb._start_ring_trip()
# end _ring_trip_of


def _one_ring_trip( operation ):
    """Makes a method of an ingestor or a retriever one operation--the
    sending of a batch, a lookup or a page of one:  it starts a ring trip
    (:class:`GPUdb._RingTrip`) on the connection, which every fail-over made
    until the method returns is counted against, so that the operation tries
    each cluster at most once.  The calls of the same method made on the
    way--a batch routed afresh after a fail-over is queued and flushed again
    from inside the flush that failed over--are part of it, and share its
    trip:  were each to start its own, the fail-overs would be counted from
    the last one, and never end.  The trip is the calling thread's own.
    """
    @functools.wraps( operation )
    def within_one_trip( self, *args, **kwargs ):
        state = _operation_of( self )
        if getattr( state, "trip", None ) is not None:
            return operation( self, *args, **kwargs )

        state.trip = self.gpudb._start_ring_trip()
        try:
            return operation( self, *args, **kwargs )
        finally:
            state.trip = None
    # end within_one_trip

    return within_one_trip
# end _one_ring_trip


def _stops_on_first_error( options ):
    """Whether, under these insert options, the first record error stops the
    ingest: when the caller asked for individual errors, and partial batches
    are off, so that the server rejects a batch at its first bad record.
    *error_handling*, when given, decides; otherwise *allow_partial_batch*.
    """
    options = options or {}
    if str( options.get( "return_individual_errors", "" ) ).lower() != "true":
        return False
    error_handling = options.get( "error_handling" )
    if error_handling:
        return str( error_handling ).lower() == "abort"
    return str( options.get( "allow_partial_batch", "" ) ).lower() != "true"
# end _stops_on_first_error


# Public Class GPUdbWorkerList
# ============================

def _connection_hostname_regex( gpudb ):
    """The connection's hostname regex, or None."""
    try:
        return gpudb.options.hostname_regex
    except Exception:
        return None
# end _connection_hostname_regex


class GPUdbWorkerList:
    """A list of worker URLs to use for multi-head ingest."""

    def __init__( self, gpudb, ip_regex = None,
                  use_head_node_only = False ):
        """Automatically populates the :class:`GPUdbWorkerList` object with the
        worker URLs for the GPUdb server to support multi-head ingest, from the
        connection's current :class:`gpudb.GPUdb.MultiHeadSnapshot`: the worker
        rank addresses the connection resolved and probed on arriving at the
        cluster.  (If multi-head
        ingest is disabled at the server, or a worker rank answers at none of
        the addresses advertised for it, the list holds the head node URL only
        and multi-head ingest is not used.)

        Each worker rank may be reached at several addresses: those the server
        advertises, its private ones, and ones built from its host's interface
        addresses.  The connection tries them in that order -- an address that
        answered for one rank first for the other ranks on its host -- and
        uses the first that answers; once per arrival at a cluster, not once
        per worker list (see :meth:`gpudb.GPUdb._probe_current_cluster_multihead`).
        An address naming this machine is not tried where the server is
        elsewhere: it would reach whatever is listening locally.

        Parameters:
            gpudb (:class:`gpudb.GPUdb`)
                The :class:`gpudb.GPUdb` client handle from which to obtain the
                worker URLs.
            ip_regex (str)
                Deprecated and ignored, with a warning.  Worker addresses are
                filtered by the connection's
                :attr:`gpudb.GPUdb.Options.hostname_regex`,
                so that one object's filter cannot decide the cluster's
                addresses for every multi-head object.
            use_head_node_only (bool)
                Optional boolean flag indicating that only head node should be
                used (for whatever reason), instead of the workers utilizing the
                multi-head feature.
        """
        # Validate the input parameter 'gpudb'
        assert isinstance(gpudb, GPUdb), ("Parameter 'gpudb' must be of "
                                          "type GPUdb; given %s"
                                          % type(gpudb) )
        # Validate the input parameter 'use_head_node_only'
        assert isinstance(use_head_node_only, bool), \
            ("Parameter 'use_head_node_only' must be a boolean value;  given "
             "%s" % str( type( use_head_node_only ) ) )

        if ip_regex is not None:
            mh_log_warn( "Ignoring the IP regex given to a GPUdbWorkerList <{}>; "
                         "worker addresses are filtered by the connection.  Use "
                         "GPUdb.Options.hostname_regex instead.".format( ip_regex ) )

        self.__from_snapshot( gpudb, gpudb._acquire_multihead_snapshot( False ), use_head_node_only )
    # end GPUdbWorkerList __init__


    @classmethod
    def _from_snapshot( cls, gpudb, snapshot, use_head_node_only = False ):
        """A list built from the given snapshot rather than the connection's
        current one, so that a rebuild's addresses and the snapshot it records
        cannot come from different probes.
        """
        workers = cls.__new__( cls )
        workers.__from_snapshot( gpudb, snapshot, use_head_node_only )
        return workers
    # end _from_snapshot


    def __from_snapshot( self, gpudb, snapshot, use_head_node_only ):
        self.worker_urls = []
        self.use_head_node_only = use_head_node_only
        self._ip_regex = None
        self.multihead_snapshot = snapshot
        # Usable from this client: enabled at the server, and every live rank
        # answering at an address advertised for it
        self._is_multihead_enabled = bool( (snapshot is not None)
                                           and snapshot.multihead_available
                                           and snapshot.worker_rank_urls )

        if (not self._is_multihead_enabled) or self.use_head_node_only:
            # The head node alone: multi-head is unavailable, or not wanted
            self.worker_urls.append( gpudb.get_url() )
            return
        # end if

        # Placeholders kept for removed ranks, so that index i stays rank i + 1
        self.worker_urls = [ (None if (url is None) else str( url )) for url in snapshot.worker_rank_urls ]
    # end __from_snapshot


    def __str__( self ):
        """String representation of the worker list.
        """
        return "{}".format( [ str(url) for url in self.worker_urls ] )
    # end __str__


    def __eq__( self, other ):
        """Override the equality operator.
        """
        # Check the type of the other object
        if not isinstance( other, GPUdbWorkerList ):
            return False

        # In order:  the list is indexed by rank, so the same addresses in
        # other slots are another list
        return ( list( self.worker_urls ) == list( other.worker_urls ) )
    # end __eq__


    def __ne__( self, other ):
        """Override the inequality operator.
        """
        return not self.__eq__( other )
    # end __ne__


    def validate_ip_address( self, ip_address ):
        """Validates the input string as an IP address (accepts IPv4 only).

        Parameters:
            ip_address  String that needs to be validated.

        Returns: true or false.
        """
        try:
            parts = ip_address.split('.')
            # Accepting IPv4 for now only
            return ( (len(parts) == 4)
                     and all(0 <= int(part) < 256 for part in parts) )
        except ValueError:
            return False
        except (AttributeError, TypeError):
            return False
    # end validate_ip_address


    def get_worker_urls( self ):
        """Returns the list of URLs for the GPUdb worker ranks.

        The list is indexed by worker rank, so that the worker indices produced
        by the server's shard routing table line up with it directly.  `None`
        signifies a rank that has been removed from the cluster -- it keeps its
        slot instead of being dropped, because dropping it would shift every
        later rank by one and misroute sharded records.

        This list is meant to be handed to :class:`GPUdbIngestor` or
        :class:`RecordRetriever`, which understand the placeholder convention;
        anything that does walk it must skip the `None` entries rather than
        assume every element is a live worker.

        The list reflects the cluster's rank layout at the time this worker list
        was built; re-read it after a topology change rather than caching it.
        """
        return self.worker_urls
    # end get_worker_urls


    def is_multihead_enabled( self ):
        """Returns whether multi-head I/O is enabled at the server and usable
        from this client: False also where a worker rank answers at none of
        the addresses advertised for it.

        Note that this does not report this list's shape.  A list built with
        *use_head_node_only* still reports True against a multi-head-enabled
        server, because the server does offer multi-head; that attribute
        carries the caller's own intent, and a consumer routing records must
        honor both.
        """
        return self._is_multihead_enabled
    # end is_multihead_enabled


    def get_ip_regex( self ):
        """Returns the IP regex, if any, used to create the worker list."""
        return self._ip_regex
    # end get_ip_regex
# end class GPUdbWorkerList




# Internal Class _ColumnTypeSize
# ==============================
class _ColumnTypeSize:
    """Contains type size information in bytes.
    """
    BOOLEAN   =   1
    CHAR1     =   1
    CHAR2     =   2
    CHAR4     =   4
    CHAR8     =   8
    CHAR16    =  16
    CHAR32    =  32
    CHAR64    =  64
    CHAR128   = 128
    CHAR256   = 256
    DATE      =   4
    DATETIME  =   8
    DECIMAL8   =  8
    DECIMAL12  = 12
    DOUBLE    =   8
    FLOAT     =   4
    INT       =   4
    INT8      =   1
    INT16     =   2
    IPV4      =   4
    LONG      =   8
    STRING    =   8
    TIME      =   4
    TIMESTAMP =   8
    ULONG     =   8
    UUID      =  16

    DECIMAL8_MAX_PRECISION = 18

    # A dict mapping column types to its size in bytes
    column_type_sizes = collections.OrderedDict()
    column_type_sizes[ GPUdbColumnProperty.BOOLEAN          ] = BOOLEAN
    column_type_sizes[ GPUdbColumnProperty.CHAR1            ] = CHAR1
    column_type_sizes[ GPUdbColumnProperty.CHAR2            ] = CHAR2
    column_type_sizes[ GPUdbColumnProperty.CHAR4            ] = CHAR4
    column_type_sizes[ GPUdbColumnProperty.CHAR8            ] = CHAR8
    column_type_sizes[ GPUdbColumnProperty.CHAR16           ] = CHAR16
    column_type_sizes[ GPUdbColumnProperty.CHAR32           ] = CHAR32
    column_type_sizes[ GPUdbColumnProperty.CHAR64           ] = CHAR64
    column_type_sizes[ GPUdbColumnProperty.CHAR128          ] = CHAR128
    column_type_sizes[ GPUdbColumnProperty.CHAR256          ] = CHAR256
    column_type_sizes[ GPUdbColumnProperty.DATE             ] = DATE
    column_type_sizes[ GPUdbColumnProperty.DATETIME         ] = DATETIME
    column_type_sizes[ GPUdbColumnProperty.DECIMAL          ] = DECIMAL8
    column_type_sizes[ GPUdbRecordColumn._ColumnType.DOUBLE ] = DOUBLE
    column_type_sizes[ GPUdbRecordColumn._ColumnType.FLOAT  ] = FLOAT
    column_type_sizes[ GPUdbRecordColumn._ColumnType.INT    ] = INT
    column_type_sizes[ GPUdbColumnProperty.INT8             ] = INT8
    column_type_sizes[ GPUdbColumnProperty.INT16            ] = INT16
    column_type_sizes[ GPUdbColumnProperty.IPV4             ] = IPV4
    column_type_sizes[ GPUdbRecordColumn._ColumnType.LONG   ] = LONG
    column_type_sizes[ GPUdbRecordColumn._ColumnType.STRING ] = STRING
    column_type_sizes[ GPUdbColumnProperty.TIME             ] = TIME
    column_type_sizes[ GPUdbColumnProperty.TIMESTAMP        ] = TIMESTAMP
    column_type_sizes[ GPUdbColumnProperty.ULONG            ] = ULONG
    column_type_sizes[ GPUdbColumnProperty.UUID             ] = UUID
# end class _ColumnTypeSize


# Internal Class _RecordKey
# =========================
_CANONICAL_QUIET_NAN = struct.unpack( "=d", struct.pack( "=Q", 0x7FF8000000000000 ) )[0]


def _canonicalize_float_key( value ):
    """Map every encoding of a floating point value to one representative.

    -0.0 becomes +0.0 and every NaN becomes one quiet NaN, matching what the
    server does when it builds a shard key.  The key's bytes are hashed to pick
    a shard, so two values that compare equal have to produce the same bytes or
    they are routed to different shards.  Infinities have a single encoding each
    and are returned unchanged.
    """
    if value == 0:      # catches -0.0 and +0.0, returns the positive one
        return 0.0
    if value != value:  # only NaN is unequal to itself
        # built from the bit pattern rather than float('nan'), whose sign is a
        # CPython implementation detail, and the server's canonical NaN is the
        # positive quiet one
        return _CANONICAL_QUIET_NAN
    return value
# end _canonicalize_float_key


class _RecordKey:
    """Represents a record key for ingestion jobs to GPUdb.  It will
    be used to check for uniqueness before sending the insertion job
    to the server.
    """


    def __init__( self, buffer_size ):
        """Initialize the RecordKey.
        """
        if (buffer_size < 1):
            raise GPUdbException( "Buffer size must be greater than "
                                  "or equal to 1; given %d" % buffer_size )

        # self.record_key = {}
        self._current_size = 0
        self._buffer_size  = buffer_size
        self._buffer_value = bytearray()
        self._is_valid = True

        # Set only for values that cannot be parsed at all (as opposed to ones
        # that are merely out of the server's supported range), so that a
        # caller looking a key up can be told what was wrong with the value it
        # supplied.  See _mark_invalid().
        self._invalid_reason = None

        # The hash value for this record key (used internally in the python API)
        self._hash_code = 0

        # The hash value for routing the record to the appropriate GPUdb worker
        self._routing_hash = 0

        # Minimum and maximum supported years for the date format
        self._MIN_SUPPORTED_YEAR = 1000
        self._MAX_SUPPORTED_YEAR = 2900

        # Some regular expressions needed later
        self._ipv4_regex = re.compile( r"^(?P<a>\d{1,3})\.(?P<b>\d{1,3})\.(?P<c>\d{1,3})\.(?P<d>\d{1,3})$" )
    # end RecordKey __init__

    @property
    def is_valid( self ):   # read-only
        """Is the key valid?"""
        return self._is_valid
    # end is_valid

    @property
    def invalid_reason( self ):   # read-only
        """Why the key is unusable, or None if it is usable or the reason is
        not worth reporting."""
        return self._invalid_reason
    # end invalid_reason

    def _mark_invalid( self, reason ):
        """Flag the key as unusable, recording why.

        When a record is being *ingested*, the value may be a deliberate
        placeholder for a column that initializes itself server-side
        ('init_with_now', 'init_with_uuid'), in which case there is nothing to
        report and nothing to route on--the server assigns the real value and
        shards on that.  When a key is being *looked up*, on the other hand, the
        caller supplied the value directly and an unparseable one is simply an
        error.  Recording the reason here lets the lookup path raise.
        """
        self._is_valid = False
        # Keep the first reason; it is the one closest to the actual problem
        if self._invalid_reason is None:
            self._invalid_reason = reason
    # end _mark_invalid

    @property
    def hash_code( self ):  # read-only
        """The hash code for the record key."""
        return self._hash_code
    # end hash_code


    def __is_buffer_full( self, throw_if_full = True ):
        """Internal function which checks whether the buffer is already full.
        """
        if ( len( self._buffer_value ) == self._buffer_size ):
            if throw_if_full:
                raise GPUdbException( "The buffer is already full!" )
            return True  # yes, buffer full, but we haven't thrown

        return False # buffer NOT full
    # end __is_buffer_full


    def __will_buffer_overflow( self, n, throw_if_overflow = True ):
        """Internal function which checks if the buffer will overflow
        if we attempt to add n more bytes.
        """
        if not isinstance(n, int):
            raise GPUdbException( "Argument 'n' must be an integer, given %s"
                             % str( type( n ) ) )
        if (n < 0):
            raise GPUdbException( "Argument 'n' must be greater than or equal"
                              " to zero; given %d" % n )
        if (len( self._buffer_value ) + n) > self._buffer_size:
            if throw_if_overflow:
                raise GPUdbException( "The buffer (of size {s}) does not "
                                      "have sufficient room in it to put {n} "
                                      "more byte(s) (current size is {curr})."
                                      "".format( s    = self._buffer_size,
                                                 n    = n,
                                                 curr = len( self._buffer_value ) ) )
                                                 # curr = self._current_size ) )
            return True # yes, will overflow, but we haven't thrown

        return False # buffer will NOT overflow
    # end __will_buffer_overflow


    def add_charN( self, val, N ):
        """Add a charN string to the buffer (can be null)--N bytes.

        The string's UTF-8 bytes, cut to N, are padded with zeroes
        and put in reverse order.  N counts bytes, not characters: padding and
        reversing by character mis-keyed any non-ASCII string, and overflowed
        the buffer for one whose bytes outnumber its characters.
        """
        # charN is N bytes long
        self.__will_buffer_overflow( N )

        # Handle nulls
        if val is None:
            self._buffer_value += bytes( N )
            return
        # end if

        val_bytes = val.encode( "utf-8" )[ : N ]

        # First, pad with any zeroes "at the end"; then, put the string in
        # little-endian order
        self._buffer_value += bytes( N - len( val_bytes ) )
        self._buffer_value += val_bytes[ ::-1 ]
    # end add_charN



    def add_boolean( self, val ):
        """Add a boolean value to the buffer (can be null)--one byte, 1 for
        true and 0 for false or null.

        Accepts a bool; a number, true if non-zero (its integer part: a NaN is
        false and an infinity true); or one of the strings "true", "false", "1"
        and "0", in any case.  Any other value cannot be parsed, and flags the
        key invalid.  The database reads "1" as true, and so does this.
        """
        self.__will_buffer_overflow( 1 )

        if val is None:
            byte = 0
        else:
            byte = _RecordKey._boolean_value( val )
            if byte is None:
                byte = 0
                self._mark_invalid( "Value '{}' could not be parsed as a boolean!"
                                    "".format( val ) )
        # end if

        self._buffer_value += struct.pack( "=B", byte )
    # end add_boolean


    @staticmethod
    def _boolean_value( val ):
        """1 or 0 for a non-null boolean value, given as :meth:`add_boolean`
        describes; None if it is not one.
        """
        if isinstance( val, numbers.Number ):
            try:
                return 1 if (int( val ) != 0) else 0
            except (ValueError, OverflowError):
                # Not a finite number: a NaN is 0, so false; an infinity is out
                # of range and saturates to a non-zero int, so true.
                return 0 if (val != val) else 1
        if isinstance( val, str ):
            text = val.strip().lower()
            if text in ("true", "1"):
                return 1
            if text in ("false", "0"):
                return 0
        return None
    # end _boolean_value


    def add_char1( self, val ):
        """Add a char1 string to the buffer (can be null)--one byte.
        """
        self.add_charN( val, 1 )
    # end add_char1


    def add_char2( self, val ):
        """Add a char2 string to the buffer (can be null)--two bytes.
        """
        self.add_charN( val, 2 )
    # end add_char2


    def add_char4( self, val ):
        """Add a char4 string to the buffer (can be null)--four bytes.
        """
        self.add_charN( val, 4 )
    # end add_char4


    def add_char8( self, val ):
        """Add a char8 string to the buffer (can be null)--eight bytes.
        """
        self.add_charN( val, 8 )
    # end add_char8


    def add_char16( self, val ):
        """Add a char16 string to the buffer (can be null)--16 bytes.
        """
        self.add_charN( val, 16 )
    # end add_char16


    def add_char32( self, val ):
        """Add a char32 string to the buffer (can be null)--32 bytes.
        """
        self.add_charN( val, 32 )
    # end add_char32


    def add_char64( self, val ):
        """Add a char64 string to the buffer (can be null)--64 bytes.
        """
        self.add_charN( val, 64 )
    # end add_char64


    def add_char128( self, val ):
        """Add a char128 string to the buffer (can be null)--128 bytes.
        """
        self.add_charN( val, 128 )
    # end add_char128


    def add_char256( self, val ):
        """Add a char256 string to the buffer (can be null)--256 bytes.
        """
        self.add_charN( val, 256 )
    # end add_char256


    def add_double( self, val ):
        """Add a double to the buffer (can be null)--eight bytes.
        """
        # Doubles are eight bytes long
        self.__will_buffer_overflow( _ColumnTypeSize.DOUBLE )

        # Handle nulls
        if val is None:
            self._buffer_value += struct.pack( "=d", 0 )
            return
        # end if

        # Add the eight bytes of the double
        self._buffer_value += struct.pack( "=d",
                                          _canonicalize_float_key( float(val) ) )
    # end add_double


    def add_float( self, val ):
        """Add a float to the buffer (can be null)--four bytes.
        """
        # Floats are four bytes long
        self.__will_buffer_overflow( _ColumnTypeSize.FLOAT )

        # Handle nulls
        if val is None:
            self._buffer_value += struct.pack( "=f", 0 )
            return
        # end if

        # Narrow to single precision BEFORE canonicalizing: a tiny negative
        # double such as -1e-46 is non-zero as a double, so it would pass the
        # zero test untouched and only then narrow to -0.0, emitting the one
        # encoding the server never hashes.
        narrowed = struct.unpack( "=f", struct.pack( "=f", float(val) ) )[0]
        self._buffer_value += struct.pack( "=f",
                                          _canonicalize_float_key( narrowed ) )
    # end add_float


    def add_int( self, val ):
        """Add an integer to the buffer (can be null)--four bytes.
        """
        # ints are four bytes long
        self.__will_buffer_overflow( _ColumnTypeSize.INT )

        # Handle nulls
        if val is None:
            self._buffer_value += struct.pack( "=i", 0 )
            return
        # end if

        # Add each of the four bytes of the integer
        self._buffer_value += struct.pack( "=i", int(val) )
    # end add_int


    def add_int8( self, val ):
        """Add an int8 to the buffer (can be null)--one byte.
        """
        # int8s are one byte long
        self.__will_buffer_overflow( _ColumnTypeSize.INT8 )

        # Handle nulls
        if val is None:
            self._buffer_value += struct.pack( "=b", 0 )
            return
        # end if

        # Add the byte of the int8
        self._buffer_value += struct.pack( "=b", int(val) )
    # end add_int8


    def add_int16( self, val ):
        """Add an int16 to the buffer (can be null)--two bytes.
        """
        # int16s two one byte long
        self.__will_buffer_overflow( _ColumnTypeSize.INT16 )

        # Handle nulls
        if val is None:
            self._buffer_value += struct.pack( "=h", 0 )
            return
        # end if

        # Add the byte of the int8
        self._buffer_value += struct.pack( "=h", int(val) )
    # end add_int8



    def add_long( self, val ):
        """Add a long to the buffer (can be null)--eight bytes.
        """
        # Longs are eight bytes long
        self.__will_buffer_overflow( _ColumnTypeSize.LONG )

        # Handle nulls
        if val is None:
            self._buffer_value += struct.pack( "=q", 0 )
            return
        # end if

        # Add the eight bytes of the long
        self._buffer_value += struct.pack( "=q", long(val) )
    # end add_long


    def add_string( self, val ):
        """Add the hash value of the given string to the buffer (can be
        null)--eight bytes.
        """
        # Longs are eight bytes long
        self.__will_buffer_overflow( _ColumnTypeSize.STRING )

        # Handle nulls
        if val is None:
            # Adding a 0 long value
            self._buffer_value += struct.pack( "=q", 0 )
            return
        # end if

        # Hash the string value
        a = mmh3.hash64( bytes(val, "utf-8"), seed = 10 )

        hash_val = a[ 0 ] # the first half

        # Add the eight bytes of the long hash value
        self._buffer_value += struct.pack( "=q", hash_val )
    # end add_string


    def add_date( self, val ):
        """Add a date (given as a string or in a date struct) to the buffer
        (can be null)--four bytes.

        Parameters:
            val (str or datetime.datetime.date)
                The date to add; if string, then in the format of "YYYY-MM-DD".
                The year must be within the range [1000, 2900].
        """
        # ints are four bytes long
        self.__will_buffer_overflow( _ColumnTypeSize.DATE )

        # Handle nulls
        if val is None:
            self._buffer_value += struct.pack( "=i", 0 )
            return
        # end if

        # For string values, convert to a date object
        if isinstance( val, basestring ):
            try:
                val = datetime.datetime.strptime( val, '%Y-%m-%d' ).date()
            except ValueError as e:
                # Date not in the correct format; so the key is invalid
                self._buffer_value += struct.pack( "=i", 0 )
                self._is_valid = False
                return
        # end if

        # The server supports years in the range [1000, 2900]
        if (val.year < self._MIN_SUPPORTED_YEAR) or (val.year > self._MAX_SUPPORTED_YEAR):
            self._buffer_value += struct.pack( "=i", 0 )
            self._is_valid = False
            return
        # end if

        # Encode the date struct's value properly
        time_tuple = val.timetuple()
        adjusted_day_of_week = ( ( ( time_tuple.tm_wday + 1 ) % 7 ) + 1 )
        date_integer = ( ( ( val.year - 1900 )  << 21 )
                         | ( val.month          << 17 )
                         | ( val.day            << 12 )
                         | ( (time_tuple.tm_yday) <<  3 )
                         # need to fix day-of-week to match the server's calculation
                         | adjusted_day_of_week )

        # Add each of the four bytes of the integer
        self._buffer_value += struct.pack( "=i", date_integer )
    # end add_date



    def add_datetime( self, val ):
        """Add a datetime (given as a string or in a date struct) to the buffer
        (can be null)--four bytes.

        Parameters:
            val (str or datetime.datetime.date)
                The date to add; if string, then in the format of
                'YYYY-MM-DD [HH:MM:SS[.mmm]]' where the time and the millisecond
                are optional.
                The allowable range is '1000-01-01 00:00:00.000' through
                '2900-01-01 23:59:59.999'.
                The year must be within the range [1000, 2900].
        """
        # ints are four bytes long
        self.__will_buffer_overflow( _ColumnTypeSize.DATETIME )

        # Handle nulls
        if val is None:
            self._buffer_value += struct.pack( "=q", 0 )
            return
        # end if

        # For string values, convert to a date object
        if isinstance( val, basestring ):
            try:
                # Time is optional
                if ":" in val: # So, the time is given
                    # Handle the optional millisecond part
                    if "." in val:
                        # Convert the milliseconds to microseconds
                        val += "000"
                    else: # No milliseconds given
                        val += ".000"
                    # end if-else

                    val = datetime.datetime.strptime( val, '%Y-%m-%d %H:%M:%S.%f' )

                else: # only date, no time given
                    val = val.strip()
                    val = datetime.datetime.strptime( val, '%Y-%m-%d' )
            except ValueError as e:
                # Date not in the correct format; so the key is invalid
                self._buffer_value += struct.pack( "=q", 0 )
                self._is_valid = False
                return
        # end if


        # The server supports years in the range [1000, 2900]
        if (val.year < self._MIN_SUPPORTED_YEAR) or (val.year > self._MAX_SUPPORTED_YEAR):
            self._buffer_value += struct.pack( "=q", 0 )
            self._is_valid = False
            return
        # end if

        # Encode the date struct's value properly
        time_tuple = val.timetuple()
        # Need to fix day-of-week to match the server's calculation
        adjusted_day_of_week = int( ( ( time_tuple.tm_wday + 1 ) % 7 ) + 1 )

        # Encode the datetime just the way the server does it
        datetime_integer = ( ( ( val.year - 1900 )        << 53 )
                             + ( val.month                << 49 )
                             + ( val.day                  << 44 )
                             + ( val.hour                 << 39 )
                             + ( val.minute               << 33 )
                             + ( val.second               << 27 )
                             + ( int(val.microsecond / 1000) << 17 )
                             + ( time_tuple.tm_yday       <<  8 )
                             + ( adjusted_day_of_week     <<  5 ) )

        # Add each of the four bytes of the integer
        self._buffer_value += struct.pack( "=q", datetime_integer )
    # end add_datetime

    def add_decimal(self, val, precision, scale):
        """Add a decimal number to the buffer (can be null)--eight or twelve bytes.

        Supports decimal(precision, scale). Dynamically determines whether to use
        8 or 12 bytes. Raises an error if value cannot fit in either.

        Parameters:
            val (str, int, float, or Decimal): The decimal value; see
                :meth:`_parse_decimal_value` for how each is read.
            precision (int): Total number of digits.
            scale (int): Number of digits after the decimal point.

        Raises:
            ValueError: If value cannot fit in 8 or 12 bytes
        """

        # Validate precision
        if not isinstance(precision, int) or precision < 1:
            raise ValueError(f"Precision must be a positive integer, got {precision}")

        # Validate scale
        if not isinstance(scale, int) or not (0 <= scale <= precision):
            raise ValueError(f"Scale must be an integer between 0 and {precision}, got {scale}")

        # Parse decimal value
        decimal_value = _RecordKey._parse_decimal_value(val, precision, scale)

        # Determine packing size based on actual value
        if precision <= _ColumnTypeSize.DECIMAL8_MAX_PRECISION:
            
            # Handle nulls
            if decimal_value is None:
                decimal_value = 0
            # Value fits in 8 bytes
            self.__will_buffer_overflow(_ColumnTypeSize.DECIMAL8)
            self._buffer_value += struct.pack("=q", decimal_value)
            return
        else:
            # Value needs 12 bytes
            self.__will_buffer_overflow(_ColumnTypeSize.DECIMAL12)

            if decimal_value is None:
                self._buffer_value += struct.pack("=QI", 0, 0)
            elif decimal_value >= 0:
                low_part = decimal_value & 0xFFFFFFFFFFFFFFFF
                high_part = (decimal_value >> 64) & 0xFFFFFFFF
                self._buffer_value += struct.pack("=QI", low_part, high_part)
            else:
                pos_value = (1 << 96) + decimal_value
                low_part = pos_value & 0xFFFFFFFFFFFFFFFF
                high_part = (pos_value >> 64) & 0xFFFFFFFF
                self._buffer_value += struct.pack("=QI", low_part, high_part)
            return


    # A decimal as the database parses it: an optional sign, digits with an
    # optional point, and an optional exponent.  Python's Decimal also takes
    # NaN, Infinity and digit-group underscores, which the database does not.
    _DECIMAL_REGEX = re.compile( r"\A[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?\Z" )

    # The legacy decimal(18,4) values that fit in eight bytes despite having 19
    # digits: those of a signed 64-bit integer, scaled by 10^4.  Exact, unlike
    # GPUdbRecordColumn's float bounds, which let 922337203685477.5808 through.
    _LEGACY_DECIMAL_MIN = Decimal( -(2 ** 63) ).scaleb( -4 )
    _LEGACY_DECIMAL_MAX = Decimal( 2 ** 63 - 1 ).scaleb( -4 )

    # Enough digits that the arithmetic below rounds nothing but the scale
    _DECIMAL_CONTEXT = Context( prec = 100, rounding = ROUND_HALF_UP )

    @staticmethod
    def _parse_decimal_value(val, precision, scale):
        """The value as an integer scaled by 10^scale, rounded half up, as the
        database hashes it; or None if it cannot be parsed or has more digits
        than the precision allows, which the caller packs as 0.

        A string is parsed as a decimal, exponent included.  A number -- int,
        float or Decimal -- is taken at its decimal value; a float, by its
        shortest representation.  A number needing rounding to the scale is
        rounded rather than refused, and with scale 0 a whole number's trailing
        zeros are kept; this
        rounds such a number as it would its string, and keeps the zeros.
        """
        if (val is None) or isinstance( val, bool ):
            return None

        if isinstance( val, str ):
            val = val.strip()
            if not _RecordKey._DECIMAL_REGEX.match( val ):
                return None
            value = Decimal( val )
        elif isinstance( val, Decimal ):
            value = val
        elif isinstance( val, numbers.Integral ):
            value = Decimal( int( val ) )
        elif isinstance( val, numbers.Real ):
            value = Decimal( repr( float( val ) ) )
        else:
            return None
        # end if

        if not value.is_finite():
            return None

        context = _RecordKey._DECIMAL_CONTEXT
        try:
            unscaled = int( value.scaleb( scale, context )
                                 .quantize( Decimal( 1 ), context = context ) )
        except InvalidOperation:
            # Too many digits to hold
            return None

        # The precision limits the digits of the scaled value, except for a
        # legacy decimal(18,4) value that fits in eight bytes
        if len( str( abs( unscaled ) ) ) > precision:
            is_legacy = ( (precision == GPUdbRecordColumn.DEFAULT_DECIMAL_PRECISION)
                          and (scale == GPUdbRecordColumn.DEFAULT_DECIMAL_SCALE)
                          and (_RecordKey._LEGACY_DECIMAL_MIN <= value <= _RecordKey._LEGACY_DECIMAL_MAX) )
            if not is_legacy:
                return None
        # end if

        return unscaled

    def add_ipv4( self, val ):
        """Add a IPv4 address to the buffer (can be null)--four bytes.

        Parameters:
            val (str)
                Must be in the form of "A.B.C.D" where A, B, C, and D are
                between 0 and 255, inclusive (e.g. 127.0.0.1).
        """
        # ints are four bytes long
        self.__will_buffer_overflow( _ColumnTypeSize.IPV4 )

        # Handle nulls
        if val is None:
            self._buffer_value += struct.pack( "=I", 0 )
            return
        # end if

        # Parse the IPv4
        match = self._ipv4_regex.match( val )
        if not match:
            # Incorrect format; so we have an invalid key
            self._buffer_value += struct.pack( "=I", 0 )
            self._is_valid = False
            return
        # end if

        # Extract the four integers
        values = match.groupdict()
        a = int( values[ "a" ] )
        b = int( values[ "b" ] )
        c = int( values[ "c" ] )
        d = int( values[ "d" ] )

        # Check that the value does not exceed 255 (no minus
        # sign allowed in the regex, so no worries about negative values)
        if (a > 255) or (b > 255) or (c > 255) or (d > 255):
            self._buffer_value += struct.pack( "=I", 0 )
            self._is_valid = False
            return
        # end if

        # Deduce the integer representing the IPv4 address
        ipv4_integer = ( (   a << 24 )
                         | ( b << 16 )
                         | ( c <<  8 )
                         |   d )

        # Add each of the four bytes of the integer
        self._buffer_value += struct.pack( "=I", ipv4_integer )
    # end add_ipv4




    def add_time( self, val ):
        """Add a time to the buffer (can be null)--four bytes.

        Parameters:
            val (str)
                Must be in the form of "HH:MM:SS[.mmm]" where the
                milliseconds are optional.
        """
        # ints are four bytes long
        self.__will_buffer_overflow( _ColumnTypeSize.TIME )

        # Handle nulls
        if val is None:
            self._buffer_value += struct.pack( "=i", 0 )
            return
        # end if

        # For string values, convert to a time object
        if isinstance( val, basestring ):
            try:
                if "." in val:
                    # Convert the milliseconds to microseconds
                    val += "000"
                else: # No milliseconds given
                    val += ".000"

                # Convert the string into a time object
                val = datetime.datetime.strptime( val, '%H:%M:%S.%f' ).time()
            except ValueError as e:
                # Date not in the correct format; so the key is invalid
                self._buffer_value += struct.pack( "=i", 0 )
                self._is_valid = False
                return
        # end if

        # Encode the time struct's value properly
        time_integer = ( ( val.hour   << 26 )
                         | ( val.minute << 20 )
                         | ( val.second << 14 )
                         | ( int(val.microsecond / 1000 ) <<  4 ) )

        # Add each of the four bytes of the integer
        self._buffer_value += struct.pack( "=i", time_integer )
    # end add_time



    def add_timestamp( self, val ):
        """Add a long timestamp to the buffer (can be null)--eight bytes.
        If the timestamp falls outside the supported year range of
        [1000, 2900], the key is flagged invalid (see :meth:`is_valid`).

        Parameters:
            val (long)
                Timestamp from the epoch in milliseconds.
        """
        # Longs are eight bytes long
        self.__will_buffer_overflow( _ColumnTypeSize.TIMESTAMP )

        # Handle nulls
        if val is None:
            self._buffer_value += struct.pack( "=q", 0 )
            return
        # end if

        # Encode the timestamp for sharding purposes
        # ------------------------------------------
        # We need to extract the year, month, day, hour etc. fields
        # from the timestamp value PRECISELY the way the server does
        # it; python's datetime deviates every so slightly such that
        # sharding causes a problem.  So, we must use the crazy long
        # calculation below with many constants.
        # Note: Do NOT delete the comments below--they keep your sanity
        #       (nor the commented out lines)
        YEARS_PER_QUAD_YEAR = 4
        DAYS_PER_YEAR       = 365   # not leap year
        DAYS_PER_QUAD_YEAR  = 1461 # (YEARS_PER_QUAD_YEAR * DAYS_PER_YEAR+1)
        DAYS_PER_WEEK       = 7
        HOURS_PER_DAY       = 24
        MINUTES_PER_HOUR    = 60
        SECS_PER_MINUTE     = 60
        MSECS_PER_SEC       = 1000
        MSECS_PER_MINUTE    = 60000 # (MSECS_PER_SEC * SECS_PER_MINUTE)
        MSECS_PER_HOUR      = 3600000 # (MSECS_PER_MINUTE * MINUTES_PER_HOUR)
        MSECS_PER_DAY       = 86400000 # (MSECS_PER_HOUR * HOURS_PER_DAY)
        # MSECS_PER_YEAR      = 31536000000 # (DAYS_PER_YEAR * MSECS_PER_DAY)
        # MSECS_PER_QUAD_YEAR = 126230400000 # (MSECS_PER_DAY * DAYS_PER_QUAD_YEAR)
        YEARS_PER_CENTURY   = 100
        # EPOCH_YEAR          = 1970
        # CENTURIES_PER_QUAD_CENTURY = 4

        # LEAP_DAYS_PER_CENTURY  = 24 # ((YEARS_PER_CENTURY / YEARS_PER_QUAD_YEAR) - 1)
        DAYS_PER_CENTURY       = 36524 # (YEARS_PER_CENTURY * DAYS_PER_YEAR + LEAP_DAYS_PER_CENTURY)
        DAYS_PER_QUAD_CENTURY  = 146097 # (CENTURIES_PER_QUAD_CENTURY * DAYS_PER_CENTURY + 1)
        # MSECS_PER_CENTURY      = 3155673600000 # (DAYS_PER_CENTURY * MSECS_PER_DAY)
        # MSECS_PER_QUAD_CENTURY = 12622780800000  # (DAYS_PER_QUAD_CENTURY * MSECS_PER_DAY)

        # YEARS_TO_EPOCH = 1969 # (EPOCH_YEAR-1) # from year 1
        YEARS_PER_QUAD_CENTURY = 400 # (YEARS_PER_CENTURY*CENTURIES_PER_QUAD_CENTURY)

        # QUAD_CENTURIES_OFFSET          =   4 # (YEARS_TO_EPOCH / YEARS_PER_QUAD_CENTURY)
        # YEAR_IN_QUAD_CENTURY_OFFSET    = 369 # (YEARS_TO_EPOCH % YEARS_PER_QUAD_CENTURY)
        # CENTURY_OF_QUAD_CENTURY_OFFSET =   3 # (YEAR_IN_QUAD_CENTURY_OFFSET / YEARS_PER_CENTURY)
        # YEAR_IN_CENTURY_OFFSET         =  69 # (YEAR_IN_QUAD_CENTURY_OFFSET % YEARS_PER_CENTURY)
        # QUAD_YEAR_OF_CENTURY_OFFSET    =  17 # (YEAR_IN_CENTURY_OFFSET / YEARS_PER_QUAD_YEAR)
        # YEAR_IN_QUAD_YEAR_OFFSET       =   1 # (YEAR_IN_CENTURY_OFFSET % YEARS_PER_QUAD_YEAR)

        # MS_EPOCH_OFFSET = (QUAD_CENTURIES_OFFSET*MSECS_PER_QUAD_CENTURY
        #                    + CENTURY_OF_QUAD_CENTURY_OFFSET*MSECS_PER_CENTURY
        #                    + QUAD_YEAR_OF_CENTURY_OFFSET*MSECS_PER_QUAD_YEAR
        #                    + YEAR_IN_QUAD_YEAR_OFFSET*MSECS_PER_YEAR)
        MS_EPOCH_OFFSET = 62135596800000


        JAN_1_0001_DAY_OF_WEEK = 1  # 0 based day of week - is a Friday (as if Gregorian calendar started in year 1)

        days_since_1 = (val + MS_EPOCH_OFFSET) // MSECS_PER_DAY
        quad_century = days_since_1  // DAYS_PER_QUAD_CENTURY
        day_of_quad_century = days_since_1 - (quad_century * DAYS_PER_QUAD_CENTURY)
        century_of_quad_century = day_of_quad_century // DAYS_PER_CENTURY
        if (century_of_quad_century == 4):
            century_of_quad_century = 3
        day_of_century = day_of_quad_century - (century_of_quad_century * DAYS_PER_CENTURY)
        quad_year_of_century = day_of_century // DAYS_PER_QUAD_YEAR
        day_of_quad_year = day_of_century - (quad_year_of_century * DAYS_PER_QUAD_YEAR)
        year_of_quad_year = day_of_quad_year // DAYS_PER_YEAR
        if (year_of_quad_year == 4):
            year_of_quad_year = 3

        # We need this extracted value
        day_of_year_field = int( day_of_quad_year - (year_of_quad_year * DAYS_PER_YEAR) + 1 )

        year = (YEARS_PER_QUAD_CENTURY * quad_century) \
               + (YEARS_PER_CENTURY * century_of_quad_century) \
               + (YEARS_PER_QUAD_YEAR * quad_year_of_century) \
               + year_of_quad_year + 1

        # The server supports years in the range [1000, 2900]; anything else
        # is an invalid timestamp, which is exactly what a column with the
        # 'init_with_now' property is given to make the server substitute
        # NOW() at insertion time.  Bail out here the same way add_date()
        # does for an out-of-range date.
        if (year < self._MIN_SUPPORTED_YEAR) or (year > self._MAX_SUPPORTED_YEAR):
            self._buffer_value += struct.pack( "=q", 0 )
            self._is_valid = False
            return
        # end if

        # We also need this extracted value
        year_field = int(year - 1900)
        ly = 1 if ((year % YEARS_PER_QUAD_CENTURY) == 0) else \
             ( 0 if ( (year % YEARS_PER_CENTURY) == 0) else \
               ( 1 if ((year % YEARS_PER_QUAD_YEAR) == 0) else 0 ) )

        month_of_year_field = None
        dy = day_of_year_field
        if (dy <= 31):
            month_of_year_field = 1
        elif (dy <= (59 + ly )):
            dy -= 31;
            month_of_year_field = 2
        elif (dy <= (90 + ly)):
            dy -= (59 + ly)
            month_of_year_field = 3
        elif (dy <= (120 + ly)):
            dy -= (90 + ly)
            month_of_year_field = 4
        elif (dy <= (151 + ly)):
            dy -= (120 + ly)
            month_of_year_field = 5
        elif (dy <= (181 + ly ) ):
            dy -= (151 + ly)
            month_of_year_field = 6
        elif (dy <= (212 + ly) ):
            dy -= (181 + ly)
            month_of_year_field = 7
        elif (dy <= (243 + ly) ):
            dy -= (212 + ly)
            month_of_year_field = 8
        elif (dy <= (273 + ly) ):
            dy -= (243 + ly)
            month_of_year_field = 9
        elif (dy <= (304 + ly) ):
            dy -= (273 + ly)
            month_of_year_field = 10
        elif (dy <= (334 + ly) ):
            dy -= (304 + ly)
            month_of_year_field = 11
        else:
            dy -= (334 + ly)
            month_of_year_field = 12    # December

        # We need all of the following extracted values
        day_of_month_field = dy
        hour_field   = int(((val + MS_EPOCH_OFFSET) / MSECS_PER_HOUR) % HOURS_PER_DAY)
        minute_field = int(((val + MS_EPOCH_OFFSET) / MSECS_PER_MINUTE) % MINUTES_PER_HOUR)
        sec_field    = int(((val + MS_EPOCH_OFFSET) / MSECS_PER_SEC) % SECS_PER_MINUTE)
        msec_field   = int((val + MS_EPOCH_OFFSET) % MSECS_PER_SEC)
        days_since_0001_from_ms = (val + MS_EPOCH_OFFSET)/ MSECS_PER_DAY
        day_of_week_field = int( ((days_since_0001_from_ms + JAN_1_0001_DAY_OF_WEEK) % DAYS_PER_WEEK) + 1 )

        timestamp = ( (   year_field          << 53 )
                      | ( month_of_year_field << 49 )
                      | ( day_of_month_field  << 44 )
                      | ( hour_field          << 39 )
                      | ( minute_field        << 33 )
                      | ( sec_field           << 27 )
                      | ( msec_field          << 17 )
                      | ( day_of_year_field   <<  8 )
                      | ( day_of_week_field   <<  5 ) )

        # Add the eight bytes of the timestamp (long)
        self._buffer_value += struct.pack( "=q", timestamp )
    # end add_timestamp


    @staticmethod
    def is_unsigned_long( value ):
        """Check if the given value is an unsigned long.  If parsable as
        as unsigned long, return the value; else, return False.  Note
        that it returns different types of things based on the parsing.
        """
        # Length of the maximum unsigned long value
        max_len = 20

        str_len = len( value )
        if ( (str_len == 0) or (str_len > max_len) ):
            return False

        # Parse the value as a long
        try:
            ulong_value = builtins.int( value )
        except ValueError as e:
            return False

        # Make sure it's within the 64-bit unsigned long range
        if ( (ulong_value < 0) or (ulong_value > 18446744073709551615) ):
            return False

        return ulong_value
    # end is_unsigned_long


    def add_ulong( self, val ):
        """Add an unsigned long to the buffer (can be null)--eight bytes.
        Given value is a string; need to parse.  If not a valid unsigned
        long value, throw an exception.

        @throws GPUdbException if the value cannot be parsed as unsigned long
        """
        # Longs are eight bytes long
        self.__will_buffer_overflow( _ColumnTypeSize.ULONG )

        # Handle nulls
        if val is None:
            self._buffer_value += struct.pack( "=q", 0 )
            return
        # end if

        ulong_value = _RecordKey.is_unsigned_long( val )
        # Make sure that zero does not get falsely evaluated
        if ( isinstance(ulong_value, bool) and (ulong_value == False) ):
            raise GPUdbException( "Value '{}' could not be parsed as an unsigned"
                                  " long!".format( val ) )

        # Add the eight bytes of the unsigned long
        self._buffer_value += struct.pack( "=Q", ulong_value )
    # end add_ulong



    # A UUID as the database hashes it: 32 hexadecimal digits, of either case,
    # with or without a hyphen at each of the four usual places
    _UUID_REGEX = re.compile( r"\A([0-9a-fA-F]{8})-?([0-9a-fA-F]{4})-?([0-9a-fA-F]{4})"
                              r"-?([0-9a-fA-F]{4})-?([0-9a-fA-F]{12})\Z" )

    @staticmethod
    def validate_uuid( value ):
        """Check if the given value is a UUID.  If parsable as a UUID, return
        its 32 hexadecimal digits; else, return False.

        Takes hexadecimal digits of either case, with or without hyphens, as
        the database does.  A UUID without hyphens used to be accepted
        only if all its digits were decimal; and one with hyphens was checked
        only for the hyphens, so a non-hexadecimal digit raised later on.
        """
        # Check that it is a string!
        if not isinstance(value, (basestring, unicode)):
            mh_log_debug( "Given UUID value {} is not a string!".format( value ) )
            return False
        # end if

        match = _RecordKey._UUID_REGEX.match( value )
        if not match:
            return False

        return "".join( match.groups() )
    # end validate_uuid


    def add_uuid( self, val ):
        """Add a UUID to the buffer (can be null)--16 bytes (128 bits).
        Given value is a string; need to parse.  If not a valid UUID, the
        key is flagged invalid (see :meth:`is_valid`).

        Note that a column with the 'init_with_uuid' property is given its
        value by the server at insertion time, so the client only ever sees
        a placeholder for it.  An unparseable value must therefore not be
        treated as an error here; it simply yields no usable key, which
        matches the behavior of :meth:`add_date`.
        """
        # Longs are eight bytes long
        self.__will_buffer_overflow( _ColumnTypeSize.UUID )

        # Handle nulls
        if val is None:
            # Add 16 0s
            for i in range( _ColumnTypeSize.UUID ):
                self._buffer_value += struct.pack( "=b", 0 )
            # end for
            return
            # self._buffer_value += struct.pack( "=q", 0 )
            # return
        # end if

        # Check that it is indeed a valid UUID (this will also extract
        # the hyphens and return just the hexadecimal digits if it is a valid
        # UUID)
        parsed_uuid = _RecordKey.validate_uuid( val )
        if (parsed_uuid is False):
            # The validating function returns False if it is an invalid UUID;
            # add 16 0s and flag the key as unusable
            for i in range( _ColumnTypeSize.UUID ):
                self._buffer_value += struct.pack( "=b", 0 )
            # end for
            self._mark_invalid( "Value '{}' could not be parsed as a UUID!"
                                "".format( val ) )
            return
        # end if

        # Store the 128-bit value in a little-endian fashion
        self._buffer_value += bytes.fromhex( parsed_uuid )[ ::-1 ]
    # end add_uuid


    def compute_hashes( self ):
        """Compute the Murmur hash of the key.
        """
        a = mmh3.hash64( bytes(self._buffer_value), seed = 10 )
        self._routing_hash = a[ 0 ] # the first half

        self._hash_code = int( self._routing_hash ^ ( self._routing_hash >> 32 ) )
    # end compute_hashes


    def route( self, routing_table ):
        """Given a routing table, return the rank of the GPUdb server that
        this record key should be routed to.

        @param routing_table  A list of integers...

        @returns the rank of the GPUdb server that this record key should be
                 routed to.
        """
        if not routing_table: # no routing info is provided
            return 0

        routing_table_len = len( routing_table )
        routing_index = (abs( self._routing_hash ) % routing_table_len )

        if (routing_index >= routing_table_len ):
            raise GPUdbException( "Computed routing index ({ind}) is out-of-bounds "
                                  "(table length {l})"
                                  "".format( ind = routing_index,
                                             l   = routing_table_len ) )

        # Return the nth element of routing_table where
        #    n == (record key hash) % (number of elements in routing_table)
        return routing_table[ routing_index ]
    # end route
# end class _RecordKey



# Internal Class _RecordKeyBuilder
# ================================
class _RecordKeyBuilder:
    """Creates RecordKey objects given a particular kind of table schema.
    """

    # A dict mapping column type to _RecordKey appropriate add functions
    _column_type_add_functions = collections.OrderedDict()
    _column_type_add_functions[ GPUdbColumnProperty.BOOLEAN          ] = _RecordKey.add_boolean
    _column_type_add_functions[ GPUdbColumnProperty.CHAR1            ] = _RecordKey.add_char1
    _column_type_add_functions[ GPUdbColumnProperty.CHAR2            ] = _RecordKey.add_char2
    _column_type_add_functions[ GPUdbColumnProperty.CHAR4            ] = _RecordKey.add_char4
    _column_type_add_functions[ GPUdbColumnProperty.CHAR8            ] = _RecordKey.add_char8
    _column_type_add_functions[ GPUdbColumnProperty.CHAR16           ] = _RecordKey.add_char16
    _column_type_add_functions[ GPUdbColumnProperty.CHAR32           ] = _RecordKey.add_char32
    _column_type_add_functions[ GPUdbColumnProperty.CHAR64           ] = _RecordKey.add_char64
    _column_type_add_functions[ GPUdbColumnProperty.CHAR128          ] = _RecordKey.add_char128
    _column_type_add_functions[ GPUdbColumnProperty.CHAR256          ] = _RecordKey.add_char256
    _column_type_add_functions[ GPUdbColumnProperty.DATE             ] = _RecordKey.add_date
    _column_type_add_functions[ GPUdbColumnProperty.DATETIME         ] = _RecordKey.add_datetime
    _column_type_add_functions[ GPUdbColumnProperty.DECIMAL          ] = _RecordKey.add_decimal
    _column_type_add_functions[ GPUdbRecordColumn._ColumnType.DOUBLE ] = _RecordKey.add_double
    _column_type_add_functions[ GPUdbRecordColumn._ColumnType.FLOAT  ] = _RecordKey.add_float
    _column_type_add_functions[ GPUdbRecordColumn._ColumnType.INT    ] = _RecordKey.add_int
    _column_type_add_functions[ GPUdbColumnProperty.INT8             ] = _RecordKey.add_int8
    _column_type_add_functions[ GPUdbColumnProperty.INT16            ] = _RecordKey.add_int16
    _column_type_add_functions[ GPUdbColumnProperty.IPV4             ] = _RecordKey.add_ipv4
    _column_type_add_functions[ GPUdbRecordColumn._ColumnType.LONG   ] = _RecordKey.add_long
    _column_type_add_functions[ GPUdbRecordColumn._ColumnType.STRING ] = _RecordKey.add_string
    _column_type_add_functions[ GPUdbColumnProperty.TIME             ] = _RecordKey.add_time
    _column_type_add_functions[ GPUdbColumnProperty.TIMESTAMP        ] = _RecordKey.add_timestamp
    _column_type_add_functions[ GPUdbColumnProperty.ULONG            ] = _RecordKey.add_ulong
    _column_type_add_functions[ GPUdbColumnProperty.UUID             ] = _RecordKey.add_uuid


    # A list of string types
    _string_types = [
        GPUdbColumnProperty.CHAR1,
        GPUdbColumnProperty.CHAR2,
        GPUdbColumnProperty.CHAR4,
        GPUdbColumnProperty.CHAR8,
        GPUdbColumnProperty.CHAR16,
        GPUdbColumnProperty.CHAR32,
        GPUdbColumnProperty.CHAR64,
        GPUdbColumnProperty.CHAR128,
        GPUdbColumnProperty.CHAR256,
        GPUdbColumnProperty.DATE,
        GPUdbColumnProperty.DATETIME,
        GPUdbColumnProperty.DECIMAL,
        GPUdbColumnProperty.IPV4,
        GPUdbRecordColumn._ColumnType.STRING,
        GPUdbColumnProperty.TIME,
        GPUdbColumnProperty.ULONG,
        GPUdbColumnProperty.UUID
    ]

    def __init__( self, record_type: GPUdbRecordType,
                  is_primary_key = False ):
        """Initializes a RecordKeyBuilder object.
        """
        # Check the input parameter type 'record_type'
        if not isinstance(record_type, GPUdbRecordType):
            raise GPUdbException("Parameter 'record_type' must be of type "
                                 "GPUdbRecordType; given %s" % str( type( record_type ) ) )

        # Validate the boolean parameters
        if is_primary_key not in [True, False]:
            raise GPUdbException( "Constructor parameter 'is_primary_key' must be a "
                                  "boolean value; given: %s" % is_primary_key )

        # Save the record schema related information
        self._record_type         = record_type
        self._record_column_names = record_type.column_names
        self._column_properties   = record_type.column_properties

        # A list of which columns are primary/shard keys
        self.routing_key_indices: Dict[int, GPUdbRecordColumn] = {}
        self.key_columns_names = []
        self.key_schema_fields = []
        self.key_schema_str = None
        self._key_types = []

        # Go over all columns and see which ones are primary or shard keys
        for i, column in enumerate( record_type.columns ):
            column_name = column.name
            column_type = column.column_type
            column_properties = column.column_properties

            is_key = False
            # Check for primary keys, if any
            if is_primary_key and column.is_primary_key:
                is_key = True
            elif ( (not is_primary_key)
                   and column.is_shard_key):
                # turned out to be a shard key
                is_key = True

            # Save the key index for primary or shard keys
            if is_key:
                self.routing_key_indices[i] = column
                self.key_columns_names.append( column_name )

                # Build the key schema fields
                key = collections.OrderedDict()
                key[ C._name ] = column_name
                key[ C._type ] = column_type
                key[ C._is_nullable ] = column.is_nullable
                self.key_schema_fields.append( key )
            # end if
        # end loop over columns

        # Check if it's a track-type
        track_type_special_columns = set(["TRACKID", "TIMESTAMP", "x", "y"])
        is_track_type = track_type_special_columns.issubset( self._record_column_names )
        if ((not is_primary_key) and is_track_type):
            track_id_index = self._record_column_names.index( "TRACKID" )
            if not self.routing_key_indices: # no primary/shard key found yet
                self.routing_key_indices.append( track_id_index )

                # Add the track ID to the schema fields for the keys
                key = collections.OrderedDict()
                key[ C._name ] = column_name
                key[ C._type ] = column_type
                self.key_schema_fields.append( key )
            elif ( (len( self.routing_key_indices ) != 1)
                   or (self.routing_key_indices[0] != track_id_index ) ):
                raise GPUdbException( "Cannot have a shard key other than "
                                      "'TRACKID' for track-type tables." )
        # end checking track-type tables


        self._key_buffer_size = 0
        if not self.routing_key_indices: # no primary/shard key found
            return None
        # end if


        # Calculate the buffer size for this type of objects/records
        # with the given primary (and/or) shard keys
        for i in self.routing_key_indices.keys():
            column = self.routing_key_indices[i]
            column_name = self.routing_key_indices[i].name
            column_type = self.routing_key_indices[i].column_type
            column_properties = self.routing_key_indices[i].column_properties

            # Check for any property related to data types
            type_related_properties = set( column_properties ).intersection( _ColumnTypeSize.column_type_sizes.keys() )
            type_related_properties = list( type_related_properties )

            # Process any special property related to the data type
            if type_related_properties:
                # Check that only one type-related property found
                if (len(type_related_properties) > 1):
                    raise GPUdbException( "Column '%s' has multiple type-related properties "
                                          "(can have at most one): %s"
                                          "" % (column_name, str( type_related_properties ) ) )
                # Use the special property and its size for the data type
                column_type = type_related_properties[ 0 ]
            # end if

            # Increment the key's buffer size and save the column type
            bytes_needed = _ColumnTypeSize.column_type_sizes[column_type]
            # Note that parameterized decimals will have a column_type of
            #   "string" at this point, and be found as such in the sizing map
            if column.is_decimal:
                bytes_needed = _ColumnTypeSize.DECIMAL8 if column.precision <= _ColumnTypeSize.DECIMAL8_MAX_PRECISION else _ColumnTypeSize.DECIMAL12

            self._key_buffer_size += bytes_needed
            self._key_types.append( column_type )
        # end loop for calculating buffer size


        # Build the key schema
        key_schema_fields_str = []
        for key in self.key_schema_fields:
            key_name = key[ C._name ]
            key_type = key[ C._type ]
            if key[ C._is_nullable ]:
                key_type = '["{_t}", "null"]'.format( _t = key_type )
            else:
                key_type = '"{_t}"'.format( _t = key_type )
            key_field_description = ( '{{"name":"{key}", "type":{_t}}}'
                                      ''.format( key = key_name,
                                                 _t  = key_type ) )
            key_schema_fields_str.append( key_field_description )
        # end loop

        key_schema_fields_str = ",".join( key_schema_fields_str )
        key_schema_fields_str = key_schema_fields_str.replace(" ", "").replace("\n","")
        self.key_schema_str = ("""{ "type" : "record",
                                   "name" : "key_schema",
                                   "fields" : [%s] }""" \
                                       % key_schema_fields_str )
        self.key_schema_str = self.key_schema_str.replace(" ", "").replace("\n","")
        self.key_schema = schema.parse( self.key_schema_str )
    # end RecordKeyBuilder __init__


    def build( self, record ):
        """Builds a RecordKey object based on the input data and returns it.

        Parameters:

            record (list, dict, OrderedDict, GPUdbRecord, or Record)
                The object from which the key is to be built.

        Returns:
            A _RecordKey object.
        """
        # Nothing to do if the key size is zero!
        if self._key_buffer_size == 0:
            return None

        # Extract the internal ordered dict if it's a GPUdbRecord
        if isinstance( record, GPUdbRecord ):
            record = record.column_values
        # end if

        # Check that we got a valid record by size
        if isinstance( record, (dict, Record, collections.OrderedDict) ):
            # Got a dict-compatible object; make sure we have the correct
            # number of columns (need to explicitly convert to a list for
            # python 3)
            record_keys = list( record.keys() )
            if record_keys != self._record_column_names:
                raise GPUdbException( "Given record must be of the type '{}'"
                                      " (with columns {}); given record has columns: {} "
                                      "".format( self._record_type.schema_string,
                                                 self._record_column_names,
                                                 record_keys ) )
            # end if

            # Need to explicitly convert to a list for python 3
            column_values = list( record.values() )
        elif isinstance( record, list ):
            # Got a list; make sure we have the correct number of columns
            num_columns = len(record)
            if ( num_columns != len(self._record_column_names)):
                raise GPUdbException( "Given record must be of the type '{}'"
                                      " (with columns {}); got a list of {}"
                                      " columns"
                                      "".format( self._record_type.schema_string,
                                                 self._record_column_names,
                                                 num_columns ) )
            # end if

            column_values = record
        else:
            # We need to at least have a dict-compatible object
            raise GPUdbException( "Give record must be a dict-compatible object "
                                  "(dict, OrderedDict, GPUdbRecord, Record) or "
                                  "a list; got {}".format( str(type( record )) ) )

        # Create and populate a RecordKey object
        record_key = _RecordKey( self._key_buffer_size )

        # Add each routing column's value to the key
        for i, key_idx in enumerate( self.routing_key_indices ):
            # Extract the value for the relevant routing column
            value = column_values[ key_idx ]

            # Based on the column's type, call the appropriate
            # Record.add_xxx() function
            column = self.routing_key_indices[key_idx]
            col_type = self._key_types[ i ]
            if column.is_decimal:
                self._column_type_add_functions[ GPUdbColumnProperty.DECIMAL ]( record_key, value, column.precision, column.scale )
            else:
                self._column_type_add_functions[ col_type ]( record_key, value )
        # end loop

        # Compute the key hash and return the key
        record_key.compute_hashes()
        return record_key
    # end build()



    def build_key_with_shard_values_only( self, key_values ):
        """Builds a RecordKey object based on the input data and returns it.

        Parameters:

            key_values (list or dict)
                Values for the sharding columns either in a list (then is
                assumed to be in the order of the sharding keys in the record
                type) or a dict.  Must not have any missing key value or any
                extra column values.

        Returns:
            A _RecordKey object.
        """
        # Nothing to do if the key size is zero!
        if (self._key_buffer_size == 0):
            return None

        # Type checking
        if ( (not isinstance(key_values, list))
             and (not isinstance(key_values, dict)) ):
            raise GPUdbException( "Argument 'key_values' must be either a list "
                                  "or a dict; given %s" % str(type( key_values )))

        # Make sure that there are the correct number of values given
        if ( len( key_values ) != len( self.key_columns_names ) ):
            raise GPUdbException( "Incorrect number of key values specified; expected "
                                  " %d, received %d" % ( len( self.key_columns_names ),
                                                         len( key_values ) ) )

        # If a dict is given, convert it into a list in the order of the key columns
        if isinstance( key_values, dict ):
            try:
                key_values = [ key_values[ _name ] for _name in self.key_columns_names  ]
            except KeyError as missing_key:
                # Did not find a column in the given values
                raise GPUdbException( "Missing value for column '%s' in input argument "
                                      "'key_values'" % missing_key)
        # end if


        # Create and populate a RecordKey object
        record_key = _RecordKey( self._key_buffer_size )

        # Add each routing column's value to the key
        for i, key_idx in enumerate( self.routing_key_indices ):
            # Extract the value for the relevant routing column
            value = key_values[ i ]

            # Based on the column's type, call the appropriate
            # Record.add_xxx() function
            column = self.routing_key_indices[key_idx]
            col_type = self._key_types[ i ]
            if column.is_decimal:
                self._column_type_add_functions[ GPUdbColumnProperty.DECIMAL ]( record_key, value, column.precision, column.scale )
            else:
                self._column_type_add_functions[ col_type ]( record_key, value )
        # end loop

        # Unlike build(), which is given a whole record to ingest and must
        # tolerate placeholders for self-initializing columns, the values here
        # were handed over by the caller expressly to be looked up.  Nothing
        # will substitute a usable value for an unparseable one, so report it
        # rather than routing the lookup on a garbage hash.
        if record_key.invalid_reason:
            raise GPUdbException( record_key.invalid_reason )

        # Compute the key hash and return the key
        record_key.compute_hashes()
        return record_key
    # end build_key_with_shard_values_only



    def build_expression_with_key_values_only( self, key_values ):
        """Builds an expression of the format "(x = 1) and is_null(y) and ..."
        where the column names would be the key's column names, and the values
        would be key's values, using the function 'is_null()' for null values.

        Parameters:

            key_values (list or dict)
                Values for the sharding columns either in a list (then is
                assumed to be in the order of the sharding keys in the record
                type) or a dict.  Must not have any missing key value or any
                extra column values.

        Returns:
            A string with the expression built based on the input values.
        """
        # Nothing to do if the key size is zero!
        if self._key_buffer_size == 0:
            return None

        # Type checking
        if ( (not isinstance(key_values, list))
             and (not isinstance(key_values, dict)) ):
            raise GPUdbException( "Argument 'key_values' must be either a list "
                                  "or a dict; given %s" % str(type( key_values )))

        # Make sure that there are the correct number of values given
        if len( key_values ) != len( self.key_columns_names ):
            raise GPUdbException( "Incorrect number of key values specified; expected "
                                  " %d, received %d" % ( len( self.key_columns_names),
                                                         len( key_values ) ) )

        # If a dict is given, convert it into a list in the order of the key columns
        if isinstance( key_values, dict ):
            try:
                key_values = [ key_values[ _name ] for _name in self.key_columns_names  ]
            except KeyError as missing_key:
                # Did not find a column in the given values
                raise GPUdbException( "Missing value for column '%s' in input argument "
                                      "'key_values'" % missing_key)
        # end if

        # Generate the expression predicates per column
        predicates = [ self.__key_predicate( self.key_columns_names[ i ],
                                             self._key_types[ i ],
                                             key_values[ i ] )
                       for i in range( len( self.routing_key_indices ) ) ]

        # Put them together to form the overall expression
        expression = " and ".join( predicates )

        return expression
    # end build_expression_with_key_values_only



    def __key_predicate( self, col_name, col_type, value ):
        """The filter predicate for one column's value, written as the server
        reads it: is_null() for a null; a
        boolean as 1 or 0; an unsigned long unquoted, since it is queried as a
        number; a string type quoted, each double quote doubled; and any other
        value as Python writes it.

        A double quote used to end the string literal early, and booleans and
        unsigned longs were written as True and "123".

        Parameters:
            col_name (str)
                The column's name.
            col_type (str)
                The column's type: its type-related property, such as
                'boolean', where it has one; otherwise its base type.
            value
                The column's value.

        Returns:
            The predicate, as a string.
        """
        if value is None:
            return "is_null({})".format( col_name )

        if (col_type == GPUdbColumnProperty.BOOLEAN):
            boolean = _RecordKey._boolean_value( value )
            if boolean is None:
                raise GPUdbException( "Value '{}' could not be parsed as a "
                                      "boolean!".format( value ) )
            return "({} = {})".format( col_name, boolean )

        if (col_type == GPUdbColumnProperty.ULONG):
            ulong_value = _RecordKey.is_unsigned_long( value )
            # Make sure that zero does not get falsely evaluated
            if isinstance(ulong_value, bool) and (ulong_value == False):
                raise GPUdbException( "Value '{}' could not be parsed as an unsigned"
                                      " long!".format( value ) )
            return "({} = {})".format( col_name, ulong_value )

        if (col_type in self._string_types):
            return '({} = "{}")'.format( col_name, str( value ).replace( '"', '""' ) )

        return "({} = {!r})".format( col_name, value )
    # end __key_predicate



    def has_key( self ):
        """Checks whether this record has any key associated with it.
        """
        return (len( self.key_columns_names ) > 0)
    # end has_key


    def has_same_key( self, other_record_key_builder ):
        """Checks if the given record key builder is equivalent
        to this one.
        """
        return (self.key_schema_str == other_record_key_builder.key_schema_str)
    # end has_same_key


    def build_expression_with_dict( self, values_dict, extra_expression = "" ):
        """Builds an expression of the format "(x = 1) and is_null(y) and ..."
        where the column names would be the key's column names, and the values
        would be key's values, using the function 'is_null()' for null values,
        based on the given dict.

        Parameters:

            values_dict (dict)
                Values for the sharding columns in a dict.  Does not do any
                check against any table's type; i.e. absolutely no error checking
                is done on the column names or the columns types or values.
            extra_expression (str)
                Any additional expression; default is an empty string

        Returns:
            A string with the expression built based on the input values.
        """
        if not isinstance( values_dict, dict ):
            raise GPUdbException( "Must provide a dict, given '{}'"
                                  "".format( str(type(values_dict)) ) )

        # Build an expression with the given values, but take care of nulls
        expression_items = []
        for key, value in values_dict.items():
            # Ensure that there is a column with the given name
            col_name = key
            if ( col_name not in self._record_column_names ):
                raise GPUdbException( "No column with name with given key "
                                      "'{}' exists in the type"
                                      "".format( col_name ) )

            # Get the column's type: its type-related property, such as
            # 'boolean' or 'ulong', where it has one, as for a key built from a
            # list of values; its base type would make a boolean an int
            column = self._record_type.get_column( col_name )
            type_properties = sorted( set( column.column_properties )
                                      .intersection( _ColumnTypeSize.column_type_sizes.keys() ) )
            col_type = type_properties[0] if type_properties else column.column_type

            # Generate the predicate based on the column value and type; a null
            # is tested by value -- testing the name wrote it as "None"
            predicate = self.__key_predicate( col_name, col_type, value )

            # Add the predicate to the list of expressions to be used
            expression_items.append( predicate )
        # end loop

        # Put the expression together
        expression = " and ".join( expression_items )

        if extra_expression:
            expression = "({}) and ({})".format( expression, extra_expression )

        return expression
    # end build_expression_with_dict

# end class _RecordKeyBuilder #########################



# Internal Class _WorkerQueue
# ===========================
class _WorkerQueue:
    """Maintains a queue for the worker nodes/ranks of the GPUdb server.
    """

    def __init__( self,
                  url = "127.0.0.1:9191",
                  capacity = 10000,
                  has_primary_key = False,
                  update_on_existing_pk = False ):
        """Creates an insertion queue for a given worker rank.
        """
        # Validate the capacity
        if (capacity <= 0):
            raise GPUdbException( "Constructor parameter 'capacity' must be a"
                                  "non-zero positive value; given: %d" % capacity )
        # Validate the boolean parameters
        if has_primary_key not in [True, False]:
            raise GPUdbException( "Constructor parameter 'has_primary_key' must be a "
                                  "boolean value; given: %s" % has_primary_key )
        if update_on_existing_pk not in [True, False]:
            raise GPUdbException( "Constructor parameter 'update_on_existing_pk' must be a "
                                  "boolean value; given: %s" % update_on_existing_pk )

        url = str( url ) # in case it's Unicode

        # Save the values
        self.url = url
        self.capacity = capacity

        # Initialize other members:
        # A queue for the data
        self.record_queue = []

    # end WorkerQueue __init__



    def get_count(self):
        return len(self.record_queue)

    def insert( self, record, key ):
        """Insert a record into the queue (if it checks out).  Return
        the queue if it becomes full afterward.

        Parameters:
            record (GPUdbRecord or OrderedDict)
                The record to be inserted.

            key (_RecordKey)
                A primary key, if any.

        Returns:
            The list of records (if the queue becomes full) or None.
        """

        self.record_queue.append(record)
        # Flush the record queue when full capacity has been reached
        if (len( self.record_queue ) == self.capacity):
            # Return whatever flush returns (which is the current/old queue)
            return self.flush()
        else:
            # return none to indicate nothing to do
            return None
    # end insert



    def flush( self ):
        """Return the current (old) record queue and create a new empty one.

        Returns:
            A list of records to be inserted.
        """
        old_queue = self.record_queue

        # Create a fresh new queue
        self.record_queue = []

        return old_queue
    # end flush


    def get_url( self ):
        """Return the URL."""
        return self.url
    # end get_url

# end class _WorkerQueue




class GPUdbIngestor:

    # Whether the object went to the head node for the want of a shard
    # mapping, and what the cluster answered when a caller-supplied worker
    # list was supplied (_cluster_answer); both are set per object where
    # they apply
    _shard_map_fallback       = False
    _supplied_worker_list_for = None

    # The default number of times insertions will be re-attempted
    # How many times a batch is resent to the same cluster after a connection
    # failure before failing over
    __DEFAULT_INSERTION_RETRY_COUNT = 7


    def __init__( self,
                  gpudb,
                  table_name,
                  record_type: GPUdbRecordType,
                  batch_size,
                  options = None,
                  workers = None,
                  is_table_replicated = None,
                  json_ingestion = False,
                  json_options = None,
                  check_permissions = True
                  ):
        """Initializes the GPUdbIngestor instance.

        Parameters:
            gpudb (:class:`gpudb.GPUdb`)
                The client handle through which the ingestion process
                is to be conducted.
            table_name (str)
                The name of the table into which records will be ingested.
                Must be an existing table.
            record_type (:class:`gpudb.GPUdbRecordType`)
                The type for the records which will be ingested.  Its columns
                must be columns of the given table, but they need not be all
                of them: any column of the table that this type leaves out is
                populated by the server from that column's own default value
                ('default', 'init_with_now' or 'init_with_uuid'), which is how
                a record omits a column altogether.  Leaving a column out
                requires a server of at least v7.2.3.18; against an older one
                the type must cover every column of the table.

                Note that the columns are fixed for the lifetime of this
                object, so records that supply a column and records that leave
                it to its default need separate ingestors.  Note also that
                supplying the column with a null value is not the same as
                leaving it out--a null is stored as a null, and does not bring
                the default into play.
            batch_size (int)
                The size of the queues; when any queue (one per worker rank of
                the database server) attains the given size, the queued records
                will be automatically flushed.  Until then, those records will
                be held client-side and not actually ingested.  (Unless
                :meth:`.flush` is called, of course.)
            options (dict of str to str)
                Any insertion options to be passed onto the GPUdb server.
                Optional parameter.
            workers (:class:`GPUdbWorkerList`)
                Optional parameter.  A list of GPUdb worker rank addresses.
            is_table_replicated (bool)
                Optional boolean flag indicating whether the table is
                replicated; if True, then multi-head ingestion will not be used
                (but the head node would be used for ingestion instead).  This
                is due to GPUdb not supporting multi-head ingestion on
                replicated tables.  None, the default, finds it out from the
                table; the table must then exist.  The table is described
                either way, to find out whether it has a primary key (see
                :attr:`table_has_primary_key`); given this flag, an ingestor
                is still made of a table that cannot be described.
            json_ingestion (bool)
                Indicates whether the `GPUdbIngestor` instance is being used to
                insert JSON records or not. Default has been set to `False`. To
                use `GPUdbIngestor` for inserting JSON records it must be set to
                True.

                `Example`

                ::

                    gpudb_ingestor = GPUdbIngestor(gpudb, table_name, record_type, ingestor_batch_size, ingestor_options, workers, json_ingestion=True)

                JSON records are spread over the worker ranks, and each
                rank's batch is sent to it.

            json_options (dict)
                Optional parameter.  How JSON records are taken: 'validate'
                (bool, default False) checks that each record is valid JSON as
                it is queued.  See :attr:`json_options`.

            check_permissions (bool)
                Optional parameter.  Whether to check, before anything else,
                that the user may insert into the table -- and update it, with
                the 'update_on_existing_pk' option; default True.  A table's
                own ingestor, made
                whether or not it will insert, does not.
        """

        # Validate input parameter 'gpudb'
        self.json_ingestion = json_ingestion

        if not isinstance(gpudb, GPUdb):
            raise GPUdbException( "Parameter 'gpudb' must be of "
                                  "type GPUdb; given %s"
                                  % str( type( gpudb ) ) )
        # Validate input parameter 'table_name'
        if not isinstance(table_name, basestring):
            raise GPUdbException( "Parameter 'table_name' must be a"
                                  "string; given %s"
                                  % str( type( table_name ) ) )
        # Validate input parameter 'record_type'
        if not isinstance( record_type, (GPUdbRecordType) ):
            raise GPUdbException( "Parameter 'record_type' must be of "
                                  "type GPUdbRecordType; given %s"
                                  % str( type( record_type ) ) )
        # Validate input parameter 'batch_size'
        if ( not isinstance(batch_size, int) or (batch_size < 1) ):
            raise GPUdbException( "Parameter 'batch_size' must be greater"
                                  " than zero; given %d" % batch_size )
        # Validate input parameter 'options'
        if not isinstance( options, (dict, type(None)) ):
            raise GPUdbException( "Parameter 'options' must be a"
                                  "dictionary, if given; given %s"
                                  % str( type( options ) ) )
        # Validate input parameter 'workers'
        if (workers and not isinstance(workers, GPUdbWorkerList)):
            raise GPUdbException( "Parameter 'workers' must be of type "
                                  "GPUdbWorkerList; given %s"
                                  % str( type( workers ) ) )
        # Validate input parameter 'is_table_replicated'
        if not isinstance( is_table_replicated, (bool, type(None)) ):
            raise GPUdbException( "Parameter 'is_table_replicated' must be of type "
                                  "a boolean value, or None; given %s"
                                  % str( type( is_table_replicated ) ) )
        # Validate input parameter 'json_options'; None takes the defaults
        self.__json_options = GPUdbIngestor.__checked_json_options( json_options or {} )
        if not isinstance( check_permissions, bool ):
            raise GPUdbException( "Parameter 'check_permissions' must be a boolean "
                                  "value; given %s" % str( type( check_permissions ) ) )

        # This instance's own logger, so that setting it for one instance
        # doesn't set it for ALL instances after that change (even if it is
        # outside of the scope of the first instance whose log level was
        # changed); unregistered, so that it goes when the instance does
        self.log = _ObjectLogger( "gpudb.GPUdbIngestor_instance_" + str( uuid.uuid4() ) )

        if (gpudb.logging_level):
            self.log.setLevel(gpudb.logging_level)

        # Save the parameter values
        self.gpudb                = gpudb
        self.table_name           = table_name
        self.record_type          = record_type
        self.batch_size           = batch_size
        # Take a copy; the option added below must not leak back to the caller
        self.options              = dict( options ) if options else {}
        self.worker_list          = workers

        # The user must be able to insert (and update, to upsert) into the
        # table, and whether it is replicated is
        # found out where not given
        if check_permissions:
            self.__check_permissions( gpudb, table_name, self.options )

        # The table as the server describes it, for whether it is replicated
        # and whether it has a primary key.  A caller who says whether it is
        # replicated does not need the table shown to go on; one who does not,
        # does.
        try:
            table_info = self.__show_table( gpudb, table_name )
        except GPUdbException as ex:
            if is_table_replicated is None:
                raise
            table_info = None
            self.__log_warn( "Could not find out whether table '{}' has a primary key, so a "
                             "batch whose outcome is unknown will not be sent again: {}"
                             "".format( table_name, str( ex ) ) )
        if is_table_replicated is None:
            is_table_replicated = self.__is_replicated( table_info )
        self.is_table_replicated  = is_table_replicated

        # Whether the table itself has a primary key, which decides whether a
        # batch may be sent again once its outcome is unknown.  The record
        # type the caller gave does not:  it may claim a key the table lacks,
        # and a second copy of the batch would then be stored beside the
        # first; or lack the key the table has, and the batch would never be
        # sent again.
        #: Whether the table has a primary key, as the server describes it;
        #: False where the table could not be described.  A batch is sent
        #: again, after a failure that leaves the first copy's outcome
        #: unknown, only where this is True.  `has_primary_key` is whether
        #: the record type given to the ingestor has one.
        self.table_has_primary_key = self.__has_primary_key( table_info )

        # The ring trip of the operation in progress on each thread (see
        # _one_ring_trip)
        self._operation = threading.local()

        # Tell the server which columns the records being sent actually carry.
        # Any column of the target table that is missing from this list gets
        # populated from its own default value ('default', 'init_with_now' or
        # 'init_with_uuid') rather than being rejected, which is what lets a
        # record omit a column altogether.  Declaring it is harmless when the
        # record type covers every column, which is the usual case.
        #
        # JSON records carry their own field names, so the server works the
        # columns out from the payload and this option does not apply.
        if ( (not self.json_ingestion)
             and (self.record_type is not None)
             and self.__is_defaults_supported() ):
            self.options[ "request_schema_str" ] = self.record_type.base_definition
        # end if

        # Keep track of the current head node being used
        self.__curr_head_node_url = self.gpudb.get_url( stringified = False )

        self.__retry_count = self.__DEFAULT_INSERTION_RETRY_COUNT

        self.count_inserted = 0
        self.count_updated  = 0

        # The object maps of the classes inserted (see insert_record)
        self.__type_object_maps = {}

        # Whether close() has been called; a closed ingestor takes no records
        self.__closed = False

        # The record errors and warnings the server has reported, until the
        # caller collects them with get_errors() and get_warnings(); and
        # whether the first error has stopped the ingest (see insert_record)
        self.__errors = []
        self.__warnings = []
        self.__error_lock = threading.Lock()
        self.__stopped_by_error = False

        # Keep track of how many times the db client has switched HA clusters
        # in order to decide later if it's time to update the worker queues
        self.num_cluster_switches = self.gpudb.get_num_cluster_switches()

        # Create the primary and shard key builders
        self.shard_key_builder   = _RecordKeyBuilder( self.record_type )
        self.primary_key_builder = _RecordKeyBuilder( self.record_type,
                                                 is_primary_key = True )

        # Save the appropriate key builders
        if self.primary_key_builder.has_key():
            # If both primary and shard keys exist; check that they're not the
            # same; if so, set them to be the same
            if ( not self.shard_key_builder.has_key()
                 or self.shard_key_builder.has_same_key( self.primary_key_builder ) ):
                self.shard_key_builder = self.primary_key_builder
        else:
            self.primary_key_builder = None

            if not self.shard_key_builder.has_key():
                self.shard_key_builder = None
        # end saving the key builders

        self.has_primary_key = (self.primary_key_builder is not None)

        # Set up the worker queues
        # ------------------------
        # Boolean flag for primary key related info
        self.update_on_existing_pk = False
        if ( self.options
             and ("update_on_existing_pk" in self.options) ):
            self.update_on_existing_pk = (self.options[ "update_on_existing_pk" ] == "true")
        # end if

        self.worker_queues = []

        # Whether the caller handed us the worker list.  A list built here is
        # built knowing whether the head node is the one to be used; a
        # caller-supplied one is not, which matters below.
        worker_list_was_supplied = (self.worker_list is not None)

        # Whether this object went to the head node because no shard mapping
        # could be read.  Kept apart from what the caller asked for:  it is a
        # fact about the cluster the connection was on, and ends when a shard
        # mapping is read again, on that cluster or a later one.
        self._shard_map_fallback = False

        # If no worker URLs are provided, get them from the server
        if not self.worker_list:
            # If the table is replicated, then we use only the head node
            self.worker_list = GPUdbWorkerList( self.gpudb,
                                                use_head_node_only = (self.is_table_replicated or self.gpudb.disable_auto_discovery))

        # Very important to know if multi-head I/O is actually enabled
        # at the server
        self.is_multihead_enabled = self.worker_list.is_multihead_enabled()
        # The snapshot this object's worker list was built from; compared
        # by identity to notice a failover, a fail-back or a re-probe
        self.last_multihead_snapshot = self.gpudb._get_current_multihead_snapshot()

        # Flag for whether to use sharding or not
        # A caller-supplied list built with use_head_node_only is a deliberate
        # request for head-node routing, and is honored as one.  It is not
        # implied by is_multihead_enabled, which reports the SERVER's flag.
        self._head_node_requested = ( self.worker_list.use_head_node_only
                                      or self.is_table_replicated
                                      or self.gpudb.disable_auto_discovery )
        # What was asked for, kept apart from what was found:  the request
        # holds for this object's life, while whether multi-head is usable is
        # a fact about the cluster the connection is on, found again at each
        # rebuild of the worker list
        self.use_head_node = ( self._head_node_requested
                               or self._shard_map_fallback
                               or (not self.is_multihead_enabled) )

        # A multi-head worker list holds the worker ranks *only* -- rank 0 is
        # deliberately skipped while the list is built -- so its index 0 is
        # rank 1, not the head node.  When the head node is the one to be used,
        # the list must therefore be the head node's own single-entry list, or
        # the worker index of 0 used for that case below would quietly send
        # every such record to rank 1 instead.  A list built just above already
        # honors this; one supplied by the caller was built without knowing
        # this object's decision, so re-derive it.  Mirrors what the worker
        # queue reconstruction already does.
        if (self.use_head_node and worker_list_was_supplied):
            self.__log_debug( "Head node is to be used; re-deriving the "
                              "caller-supplied worker list as head-node-only" )
            self.worker_list = GPUdbWorkerList( self.gpudb, use_head_node_only = True )
        # end if

        # A worker list the caller supplied is the caller's:  it is left as
        # it is by a rebuild that finds the cluster as it was when the list
        # was supplied, and replaced by the connection's own once the
        # connection is on another cluster, or the cluster's ranks or their
        # addresses have changed, or multi-head can no longer be used there.
        self._supplied_worker_list_for = (
            _cluster_answer( self.gpudb,
                             (getattr( self.worker_list, "multihead_snapshot", None )
                              or self.last_multihead_snapshot) )
            if (worker_list_was_supplied and (not self.use_head_node))
            else None )

        # Create worker queues per worker URL
        for worker in self.worker_list.get_worker_urls():
            # Handle removed ranks
            if not worker:
                self.worker_queues.append( None )
                continue

            try:
                wq = _WorkerQueue( worker,
                                   self.batch_size,
                                   has_primary_key = self.has_primary_key,
                                   update_on_existing_pk = self.update_on_existing_pk )
                self.worker_queues.append( wq )
            except Exception as e:
                raise GPUdbException( GPUdbException.stringify_exception( e ) )
        # end loop over workers

        # Get the number of workers
        if not self.worker_list:
            self.num_ranks = 1
        else:
            self.num_ranks = len( self.worker_list.get_worker_urls() )

        # Note that num_ranks above counts rank *slots*, not live workers: a
        # removed rank keeps its slot so that routing-table indices stay
        # aligned with the rank numbering.  Records that have no shard key to
        # route on must therefore be spread over the live slots only.
        self.live_worker_indices = self.__compute_live_worker_indices( self.worker_queues )

        # Set the routing table, iff multi-head I/O is turned on
        # AND the table is not replicated
        self.routing_table = None
        self._shard_version = None
        self._shard_update_time = None
        if ( not self.use_head_node
             and (self.primary_key_builder or self.shard_key_builder) ):

            # Since it's the first time, there's no need to "REconstruct"
            # the queues
            self.__update_worker_queues( self.num_cluster_switches,
                                         do_reconstruct_worker_queues = False )
        # end if

    # end GPUdbIngestor __init__


    def __object_as_dict( self, record ):
        """The record, or if it is an object of a class mapped to the type--a
        dataclass, or a class with an object map registered with the client
        (GPUdb.add_known_type_object_map())--a dict of its column values.
        """
        if ( (self.record_type is None)
             or isinstance( record, (list, tuple, dict, GPUdbRecord, Record, basestring, bytes) ) ):
            return record
        object_class = type( record )
        if object_class not in self.__type_object_maps:
            self.__type_object_maps[ object_class ] = self.gpudb._type_object_map_for( object_class, self.record_type )
        type_object_map = self.__type_object_maps[ object_class ]
        return record if (type_object_map is None) else type_object_map.to_dict( record )
    # end __object_as_dict


    @staticmethod
    def __check_permissions( gpudb, table_name, options ):
        """Raises a GPUdbException unless the user may insert into the table,
        and, with 'update_on_existing_pk', update it.
        """
        def has( permission ):
            response = gpudb.has_permission( "", table_name, "table", permission, {} )
            if not response.is_ok():
                raise GPUdbException( "Could not check the {} permission on table '{}': {}"
                                      "".format( permission, table_name, response.get_error_msg() ) )
            return response[ "has_permission" ]

        upserting = str( options.get( "update_on_existing_pk", "" ) ).lower() == C._true
        if (not has( "insert" )) or (upserting and (not has( "update" ))):
            raise GPUdbException( "User {} doesn't have requisite permissions on the "
                                  "table {} to use GPUdbIngestor"
                                  "".format( gpudb.username, table_name ) )
    # end __check_permissions


    @staticmethod
    def __show_table( gpudb, table_name ):
        """The table as /show/table describes it; raises a GPUdbException if
        the table cannot be shown.  A request that fails is raised as it is; a
        reply that rejects the request is raised with the server's message,
        which says whether the table is missing, the user may not see it, or
        something else.
        """
        # The client's own read:  sent again after a failure that leaves its outcome unknown
        with GPUdb._own_read():
            response = gpudb.show_table( table_name, options = {} )
        if not response.is_ok():
            raise GPUdbException( "Table '{}' cannot be ingested into: {}"
                                  "".format( table_name, response.get_error_msg() ) )
        return response
    # end __show_table


    @staticmethod
    def __is_replicated( table_info ):
        """Whether the table is replicated, from its description
        (:meth:`__show_table`).
        """
        return bool( table_info[ C._table_descriptions ] ) and \
               (C._replicated in table_info[ C._table_descriptions ][0])
    # end __is_replicated


    @staticmethod
    def __has_primary_key( table_info ):
        """Whether the table has a primary key, from the column properties
        its description (:meth:`__show_table`) lists; False where there is no
        description to go by.
        """
        if table_info is None:
            return False
        try:
            properties = table_info[ C._table_properties ]
        except (KeyError, TypeError, AttributeError):
            return False
        if (not properties) or (not properties[0]):
            return False
        return any( (column_properties is not None) and (C._pk in column_properties)
                    for column_properties in properties[0].values() )
    # end __has_primary_key
    # end __is_replicated


    def __is_defaults_supported( self ):
        """Whether the server is new enough to honor the 'request_schema_str'
        insertion option, and so to populate a column that the records being
        sent leave out from that column's default value.

        Returns False if the server version is not known, so that an
        insertion is never sent an option the server might not understand.
        """
        server_version = self.gpudb.server_version

        if not isinstance( server_version, GPUdb.Version ):
            return False

        # Phrased as "the required version is not newer than the server's" to
        # match the other APIs, and because Version defines '>' but not '>='
        return not (_DEFAULT_COLUMN_VALUES_VERSION > server_version)
    # end __is_defaults_supported


    def __force_failover( self, curr_url, trip ):
        """Force a high-availability cluster failover.  The connection
        switches to the
        next usable cluster and probes it for multi-head on arrival (see
        :meth:`GPUdb._probe_current_cluster_multihead`), so there is nothing
        left to check here: the cluster is usable through its head node
        whatever its workers answered, and the next rebuild of the worker
        queues adopts what the probe found.

        Parameters:
            curr_url (str or :class:`GPUdb.URL`)
                The head node URL of the currently active cluster.
            trip (:class:`GPUdb._RingTrip`)
                The ring trip of the batch the failure belongs to, which
                bounds the fail-overs made for it.

        Raises:
            GPUdbException if a successful failover could not be achieved.
        """
        self.gpudb._GPUdb__switch_url( curr_url, trip )
        self.__curr_head_node_url = self.gpudb.get_url( stringified = False )
        self.num_cluster_switches = self.gpudb.get_num_cluster_switches()
    # end __force_failover


    def __is_on_another_cluster( self ):
        """Whether the db client's current cluster is no longer the one the
        worker queues were built for.  A failback does not count as a cluster
        switch, so this compares the head node URLs, before each flush.
        """
        return str( self.__curr_head_node_url ) != str( self.gpudb.get_url( stringified = False ) )
    # end __is_on_another_cluster


    def __worker_ranks_may_be_usable_again( self ):
        """Whether this object sends records through the head node for want
        of usable worker ranks -- not by the caller's request, and not for
        want of a shard mapping -- and the connection has probed the cluster
        again since the worker queues was built.  The verdict it was built on may
        then have changed, so it is rebuilt first; without this an object
        kept to the head node until the client changed cluster.
        """
        if ( (not self.use_head_node) or self._head_node_requested or self._shard_map_fallback ):
            return False
        current = self.gpudb._get_current_multihead_snapshot()
        return (current is not None) and (current is not self.last_multihead_snapshot)
    # end __worker_ranks_may_be_usable_again


    def __update_worker_queues( self, count_cluster_switches,
                                do_reconstruct_worker_queues = True ):
        """Update the shard mapping for the ingestor.

        Note:  This needs to reconstruct the worker queues even in head
               node-only mode, as the flush call will use the
               worker URL regardless of what mode it's in.  In head node-only
               mode, there will be one "worker" with the rank 0 URL.

        Parameters:
            count_cluster_switches (int)
                Integer keeping track of how many times inter-cluster failover
                has happened.
            do_reconstruct_worker_queues (bool)
                When True, the worker queues will be re-constructed based on
                the new cluster configuration.  The records that are already in
                the existing queues will be re-processed to be saved in the
                new queues.

        Returns:
            A boolean flag indicating if the shard mapping was updated.
        """

        # Whether the server reported a shard mapping change, which can move
        # rank addresses without moving the connection
        shard_mapping_changed = False
        # The connection failure that kept the shard mapping from being read,
        # for the operation in progress to report; None once it is read
        _operation_of( self ).routing_failure = None
        try:
            # Get the sharding assignment ranks
            # The client's own read:  sent again after a failure that leaves its outcome unknown
            with GPUdb._own_read():
                shard_info = self.gpudb.admin_show_shards()

            if not shard_info.is_ok():
                raise GPUdbException( shard_info.get_error_msg() )

            # Get the shard version
            new_shard_version = shard_info[ C._shard_version ]
            shard_mapping_changed = (self._shard_version != new_shard_version)

            # No-op if the shard version hasn't changed (and it's not the first time)
            if self._shard_version and (self._shard_version == new_shard_version):
                # Also check whether the connection moved to a different
                # cluster -- by failover, or by fail-back, which the switch
                # count does not show -- or re-probed this one, since this
                # object last built its worker list: the snapshot it built
                # from is then no longer the current one
                curr_snapshot = self.gpudb._get_current_multihead_snapshot()
                if curr_snapshot is self.last_multihead_snapshot:
                    self.__log_debug( "Same cluster and shard version" )

                    if do_reconstruct_worker_queues:
                        # The caller needs to know if we ended up updating the
                        # queues
                        return self.__reconstruct_worker_queues_and_requeue_records( False )
                    # end if

                    # Not appropriate to update worker queues; then no change
                    # has happened
                    self.__log_debug( "Returning false" )
                    return False # nothing to do
                # end if

                # Record the cluster now current, so the next call compares
                # against it rather than against the one left behind
                self.last_multihead_snapshot = curr_snapshot
                self.num_cluster_switches = self.gpudb.get_num_cluster_switches()

            # Save the new shard version and also when we're updating the mapping
            self._shard_version = new_shard_version
            self._shard_update_time = time.time()

            # Subtract 1 from each value of the routing_table
            # (because the 1st worker rank is the 0th element in the worker list)
            self.routing_table = [(rank-1) for rank in shard_info[ C._shard_ranks ] ]
        except GPUdbException as ex:
            # Couldn't get the current shard assignment info; see if this is due
            # to cluster failure
            if ex.is_connection_failure():
                # Could not update the worker queues because we can't connect
                # to the database
                self.__log_debug( "Had connection failure: {}".format( str(ex) ) )
                _operation_of( self ).routing_failure = str( ex )
                # TODO: ensure this bit is still needed
                # # Check if the db client has failed over to a different HA
                # # ring node
                # if (self.num_cluster_switches == self.gpudb.get_num_cluster_switches()):
                #     return False # nothing to do; some other problem
                # # Update the HA ring node switch tracker
                # self.num_cluster_switches = self.gpudb.get_num_cluster_switches()

                return False
            else: # unknown error no handled here
                raise ex
            # end if
        # end except

        # If we get here, then we may have done a cluster failover during
        # /admin/show/shards; so update the current head node url & count of
        # cluster switches
        self.__curr_head_node_url = self.gpudb.get_url( stringified = False )
        self.num_cluster_switches      = self.gpudb.get_num_cluster_switches()

        if do_reconstruct_worker_queues:
            # A shard mapping was read:  an object that had gone to the head
            # node for the want of one routes by it again
            if self.routing_table:
                self._shard_map_fallback = False
            self.__reconstruct_worker_queues_and_requeue_records( shard_mapping_changed )

        self.__log_debug( "Returning true" )
        return True # the shard mapping was updated indeed
    # end __update_worker_queues



    def __reconstruct_worker_queues_and_requeue_records( self, topology_may_have_moved = False ):
        """Based on a freshly fetched worker list, re-constructs the
        worker queues and re-queues already queued records.

        Parameters:
            topology_may_have_moved (bool)
                What this rebuild observed, not what it wants done: True where
                the server reported a shard mapping change, which can move
                rank addresses without moving the connection, so the
                connection re-probes before answering; False after a cluster
                change, which the switch itself already probed.

        Returns:
           Boolean indicating whether we ended up reconstructing the worker
           queues or not.
        """
        # Ask the connection for the current cluster's addresses, and adopt
        # those of whichever cluster it is on now -- how an ingestor follows a
        # failover.  Built from that very snapshot, so that the addresses and
        # the snapshot recorded below cannot come from different probes.
        snapshot = self.gpudb._acquire_multihead_snapshot( topology_may_have_moved )

        # The caller's own list stays while the cluster answers as it did
        # when the list was supplied -- the same cluster, ranks and
        # addresses, with multi-head usable -- unless the shard mapping
        # could not be read and the head node is all there is to send to.
        # A rank added, removed or moved ends it:  the shard mapping names
        # ranks by their place in the cluster's own list.
        if self._supplied_worker_list_for is not None:
            if ( (not self._shard_map_fallback)
                 and (self._supplied_worker_list_for == _cluster_answer( self.gpudb, snapshot )) ):
                self.last_multihead_snapshot = snapshot
                return False
            # end if
            self._supplied_worker_list_for = None
        # end if

        new_worker_list = GPUdbWorkerList._from_snapshot(
                self.gpudb, snapshot,
                use_head_node_only = (self._head_node_requested or self._shard_map_fallback) )
        self.__log_debug( "Current worker list: {}".format( str(self.worker_list) ) )
        self.__log_debug( "New worker list:     {}".format( str(new_worker_list) ) )
        if (new_worker_list == self.worker_list):
            return False # nothing to do since the worker list did not change

        # Update the worker list, and remember the exact answer its addresses
        # came from -- not the cluster -- so that a re-probe of the same
        # cluster counts as a change
        self.worker_list  = new_worker_list
        self.last_multihead_snapshot = snapshot
        new_workers       = self.worker_list.get_worker_urls()
        new_worker_queues = []
        self.__log_debug( "New workers: {}".format( str(new_workers) ) )

        # Create worker queues per worker URL
        for worker in new_workers:
            # Handle removed ranks
            if not worker:
                new_worker_queues.append( None )
                continue

            try: # adding a queue for a currently active rank
                wq = _WorkerQueue( worker,
                                   self.batch_size,
                                   has_primary_key = self.has_primary_key,
                                   update_on_existing_pk = self.update_on_existing_pk )
                new_worker_queues.append( wq )
            except Exception as e:
                # In case the exception has no message, we need to stringify
                # the exception properly to at least get the exception type
                raise GPUdbException( GPUdbException.stringify_exception( e ) )
        # end loop over workers

        # Get the number of workers
        self.num_ranks = len( new_workers )

        # Save the new queue for future use, and with it whether the head
        # node is the one to use:  a list that is the head node alone, because
        # multi-head is not usable on this cluster, is indexed by 0 and not by
        # the shard mapping; and one that holds the worker ranks again is
        # routed by the mapping again
        old_worker_queues  = self.worker_queues
        self.is_multihead_enabled = self.worker_list.is_multihead_enabled()
        self.use_head_node = ( self._head_node_requested
                               or self._shard_map_fallback
                               or (not self.is_multihead_enabled) )
        self.worker_queues = new_worker_queues

        # Recompute which slots hold a live worker.  This has to happen from
        # the *new* queues and after the swap above, because the records
        # drained from the old queues are re-inserted below and will be routed
        # using it.
        self.live_worker_indices = self.__compute_live_worker_indices( self.worker_queues )

        # Re-queue any existing queued records
        for old_queue in old_worker_queues:
            if old_queue:
                self.insert_records( old_queue.flush() )
        # end loop

        self.__log_debug( "Worker list was updated, returning true" )
        return True # we did change the queues!
    # end __reconstruct_worker_queues_and_requeue_records


    @staticmethod
    def __compute_live_worker_indices( worker_queues ):
        """Returns the indices of the slots of the given worker queue list
        that hold a live worker.

        A rank that has been removed from the cluster keeps its slot in the
        worker list -- as `None` -- so that the worker indices produced by the
        server's routing table stay aligned with the rank numbering.  Such a
        slot holds no queue, so it must never be handed a record.
        """
        return [ i for i, queue in enumerate( worker_queues )
                 if queue is not None ]
    # end __compute_live_worker_indices


    def __get_random_worker_index( self ):
        """Returns the index of a randomly chosen *live* worker, for records
        that carry no shard key to be routed on.

        Raises:
            :class:`GPUdbException`
                If no rank slot holds a live worker.
        """
        if not self.live_worker_indices:
            raise GPUdbException( "No live worker rank is available for "
                                  "insertion; all {} worker rank slot(s) are "
                                  "empty (removed ranks)"
                                  "".format( len( self.worker_queues ) ) )

        return random.choice( self.live_worker_indices )
    # end __get_random_worker_index


    def __get_worker_queue( self, worker_index ):
        """Returns the worker queue at the given index.

        Validates both ends of the contract: an index past the end of the
        worker list, and an index naming the empty slot that a removed rank
        leaves behind so that routing-table indices stay aligned with the rank
        numbering.

        Raises:
            :class:`GPUdbException`
                If the index does not name a live worker.
        """
        if (worker_index >= len( self.worker_queues )):
            raise GPUdbException( "Sharded worker index is out of bound: {} "
                                  "(# worker ranks {})"
                                  "".format( worker_index,
                                             len( self.worker_queues ) ) )

        worker_queue = self.worker_queues[ worker_index ]

        if worker_queue is None:
            raise GPUdbException( "Worker rank with index {} has been removed "
                                  "from the cluster; it cannot accept records "
                                  "(# worker ranks {})"
                                  "".format( worker_index,
                                             len( self.worker_queues ) ) )

        return worker_queue
    # end __get_worker_queue


    def __is_log_level_trace_enabled( self ):
        """Returns whether the trace log level is enabled.  This is
        often required when we need to log messages very judiciously.
        Since string concatenation takes a long time, we don't want to
        create the log message if trace level is not enabled.
        """
        return self.log.isEnabledFor( logging.TRACE )
    # end __is_log_level_trace_enabled


    def __log_debug( self, message ):
        if not self.log.isEnabledFor( logging.DEBUG ):
            # No-op if debug is not enabled.  This is important
            # because the inspect module is a time killer!
            return
        # end if

        # Get calling method's information from the stack
        stack = inspect.stack()
        # stack[1] gives the previous/calling function
        filename = stack[1][1].split("/")[-1]
        ln       = stack[1][2]
        func     = stack[1][3]

        self.log.debug( "[GPUdbIngestor::{fn}::{line}::{func}]  {msg}"
                        "".format( fn = filename,
                                   func = func, line = ln,
                                   msg = message ) )
    # end __log_debug

    def __log_trace( self, message ):
        if not self.log.isEnabledFor( logging.TRACE ):
            # No-op if trace is not enabled.  This is important
            # because the inspect module is a time killer!
            return
        # end if

        # Get calling method's information from the stack
        stack = inspect.stack()
        # stack[1] gives the previous/calling function
        filename = stack[1][1].split("/")[-1]
        ln       = stack[1][2]
        func     = stack[1][3]

        self.log.trace( "[GPUdbIngestor::{fn}::{line}::{func}]  {msg}"
                        "".format( fn = filename,
                                   func = func, line = ln,
                                   msg = message ) )
    # end __log_trace

    def __log_warn( self, message ):
        self.log.warning( "[GPUdbIngestor] {}".format( message ) )
    # end __log_warn

    def __log_info( self, message ):
        self.log.info( "[GPUdbIngestor] {}".format( message ) )
    # end __log_info

    def __log_error( self, message ):
        self.log.error( "[GPUdbIngestor] {}".format( message ) )
    # end __log_error


    def get_gpudb( self ):
        """Return the instance of GPUdb client used by this ingestor."""
        return self.gpudb
    # end get_gpudb


    @staticmethod
    def __checked_json_options( json_options ):
        """The JSON options over their defaults, validated: a dict with
        'validate' (a boolean)."""
        if ( (not isinstance( json_options, dict ))
             or (set( json_options ) - { "validate" })
             or (not isinstance( json_options.get( "validate", False ), bool )) ):
            raise GPUdbException( "Parameter 'json_options' must be a dict with "
                                  "'validate' (a boolean), or None; given %s"
                                  % str( json_options ) )
        return dict( { "validate": False }, **json_options )
    # end __checked_json_options


    @property
    def json_options( self ):
        """How JSON records are taken, as a dict: 'validate' (bool, default
        False) checks that each record is valid JSON as it is queued.

        A copy; set the property to change them.  The options in force when a
        record is queued apply to it, so a change applies to the records
        queued after it, whichever batch they land in.  An ingestor of JSON
        records refuses None; give a dict, ``{}`` for the defaults.
        """
        return dict( self.__json_options )
    # end json_options


    @json_options.setter
    def json_options( self, value ):
        if value is None:
            if self.json_ingestion:
                raise GPUdbException( "Property 'json_options' cannot be None on an "
                                      "ingestor of JSON records; give a dict, {} for "
                                      "the defaults" )
            value = {}
        self.__json_options = GPUdbIngestor.__checked_json_options( value )
    # end json_options setter


    @property
    def retry_count( self ):
        """Return the number of times a batch is sent again to the same
        server, where a re-send is allowed, before failing over to another
        cluster in the HA ring (or, with none, failing).  Default 7.

        This is the batch's whole budget:  it is used in place of the
        connection's :attr:`GPUdb.Options.max_retries`, not on top of it.

        A batch is sent again when the server cannot have acted on the first
        copy:  the connection could not be made, or was lost before the batch
        was written in full; the server was too busy to take it (HTTP 502,
        503 or 504); or a rank refused it while not yet ready, when each
        re-send waits first (1, 2, 4, then 8 seconds).  A batch whose outcome
        is unknown -- written in full, with no complete reply, or a rank
        failed while handling it -- is sent again only into a table with a
        primary key, where the server skips the records the first copy
        stored; :meth:`get_warnings` then reports the collisions the second
        copy met as records that may already have been stored.  Into a table
        without one, a second copy could store the records twice, so the
        batch is failed over instead.  A batch the server refuses is not
        sent again."""
        return self.__retry_count
    # end retry_count

    @retry_count.setter
    def retry_count( self, value ):
        """Sets the number of times a batch is sent again to the same server
        before failing over; see the getter.  Must be zero or more."""
        try:
            value = int( value )
        except:
            raise GPUdbException( "Expected a numeric value, got: '{}'"
                                  "".format( value ) )
        # end try

        if ( value < 0 ):
            raise GPUdbException( "Expected a positive integer; got '{}'"
                                  "".format( value ) )
        # end if

        self.__retry_count = value
    # end retry_count


    def get_table_name( self ):
        """Return the GPUdb table associated with this ingestor."""
        return self.table_name
    # end get_table_name


    def get_batch_size( self ):
        """Return the batch_size used for this ingestor."""
        return self.batch_size
    # end get_batch_size


    def get_options( self ):
        """Return the options used for this ingestor."""
        return self.options
    # end get_options


    def get_count_inserted( self ):
        """Return the number of records inserted thus far."""
        return self.count_inserted
    # end get_count_inserted


    def get_count_updated( self ):
        """Return the number of records updated thus far."""
        return self.count_updated
    # end get_count_updated


    def get_errors( self ):
        """Return the record errors the server has reported since the last
        call, from every batch: an :class:`InsertionException` for each
        rejected record, carrying that record.  The server reports them only
        under the *return_individual_errors* insert option.

        If the first error stopped the ingest (see :meth:`insert_record`), the
        ingestor takes records again once this has returned it.

        The errors are kept until read: with partial batches on, an application
        inserting with *return_individual_errors* must call this now and then,
        or they accumulate for the ingestor's lifetime, without a bound
        (the warnings likewise, through :meth:`get_warnings`).
        """
        with self.__error_lock:
            errors, self.__errors = self.__errors, []
            self.__stopped_by_error = False
        return errors
    # end get_errors


    def get_warnings( self ):
        """Return the warnings the server has reported since the last call,
        from every batch, each as an :class:`InsertionException`.
        """
        with self.__error_lock:
            warnings, self.__warnings = self.__warnings, []
        return warnings
    # end get_warnings


    def __gather_errors( self, info, queue, url, uncertain_failure = None ):
        """Keep the record errors and warnings of a batch's response for
        :meth:`get_errors` and :meth:`get_warnings`; and stop the ingest at
        the first error if the insert options say so.

        For a batch that was sent again after a failure that left the first
        copy's outcome unknown (`uncertain_failure`), a primary key collision
        is kept as a warning that the record may already have been stored,
        and not as an error.
        """
        errors, warnings = _insert_errors_and_warnings( info, queue, url )
        errors, warnings = _possibly_stored( errors, warnings, queue, url, uncertain_failure )
        if not (errors or warnings):
            return

        with self.__error_lock:
            self.__errors.extend( errors )
            self.__warnings.extend( warnings )
            if errors and _stops_on_first_error( self.options ) and not self.__stopped_by_error:
                self.__stopped_by_error = True
                self.__log_warn( "Not taking records after the server rejected one, with partial "
                                 "batches off; get_errors() returns the error" )
    # end __gather_errors


    def set_logger_level( self, log_level ):
        """Set the log level for the GPUdb multi-head I/O module.

        Parameters:
            log_level (int, long, or str)
                A valid log level for the logging module
        """
        try:
            self.log.setLevel( log_level )
        except (ValueError, TypeError, Exception) as ex:
            raise GPUdbException("Invalid log level: '{}'"
                                 "".format( GPUdbException.stringify_exception( ex ) ))
    # end set_client_logger_level


    def __encode_data_for_insertion( self, records, record_encoding = "binary" ):
        """Encode the given records for insertion.

        Parameters:
            records (list)
                A list of un-encoded records.

            record_encoding (str)
                The encoding to use for the insertion.  Allowed values are:

                * ``binary``
                * ``json``

                The default values is 'binary'.

        Returns:
            A list of encoded records.
        """
        # Encode the object into binary if not already encoded
        if record_encoding == "binary":
            if isinstance( records[0], GPUdbRecord ):
                encoded_records = [ record.binary_data for record in records ]
            else:
                encoded_records = [ GPUdbRecord( self.record_type, record ).binary_data for record in records ]
        else:
            if isinstance( record, GPUdbRecord ):
                encoded_records = [ record.column_values for record in records ]
            else:
                encoded_records = records
        # end if-else

        return encoded_records
    # end __encode_data_for_insertion


    def insert_record( self, record, record_encoding = "binary",
                       is_data_encoded = True ):
        """Queues a record for insertion into GPUdb. If the queue reaches the
        :meth:`batch size <get_batch_size>`, all records in the queue will be
        inserted into GPUdb before the method returns. If an error occurs while
        inserting the records, the records will no longer be in the queue nor in
        GPUdb; catch :class:`InsertionException` to get the list of records that
        were being inserted if needed (for example, to retry).

        Parameters:
            record (list, dict, collections.OrderedDict, :class:`gpudb.GPUdbRecord`, Record, object, or JSON)
                The record to insert.  An object is of a dataclass whose
                fields are named as the columns, or of a class with a
                :class:`gpudb.TypeObjectMap` registered with the client.

            record_encoding (str)
                The encoding to use for the insertion.  Allowed values are:

                * ``binary``
                * ``json``

                The default value is ``binary``.


            is_data_encoded (bool)
                Indicates if the data has already been encoded (so that we don't
                do double encoding).  Use ONLY if the data has already been
                encoded.  Default is True.

        With the *return_individual_errors* insert option and partial batches
        off, the server rejects a batch at its first bad record; the ingestor
        then takes no more records, so that none after that one are inserted,
        until :meth:`get_errors` has returned the error.  The records given
        meanwhile are dropped.

        Raises:
            :class:`InsertionException`
                If an error occurs while inserting.
        """
        # A closed ingestor would hold records that nothing flushes
        if self.__closed:
            raise GPUdbException( "This GPUdbIngestor, for table '{}', is closed; it takes no "
                                  "more records".format( self.table_name ) )

        # Stopped at the first error (see above)
        if self.__stopped_by_error:
            return None

        # An object of a class mapped to the type goes as a dict of its values
        if not self.json_ingestion:
            record = self.__object_as_dict( record )

        # If a dict is given, convert it into a GPUdbRecord object
        if isinstance( record, dict ):
            record = GPUdbRecord( self.record_type, record )

        if not isinstance( is_data_encoded, bool ):
            raise GPUdbException( "Input parameter 'is_data_encoded' must be "
                                  "boolean; given '{}'"
                                  "".format( str(type( is_data_encoded )) ) )

        record_is_json = None

        if self.json_ingestion:
            # A JSON record is text; parsed to check it only with the
            # 'validate' JSON option
            if not isinstance( record, basestring ):
                raise GPUdbException( "Input parameter 'record' must be a JSON "
                                      "record (a string); given %s" % str( type( record ) ) )
            if record.lstrip().startswith( "[" ):
                raise GPUdbException("Input parameter 'record' cannot be a JSON array, must be a single JSON record")
            if self.__json_options[ "validate" ] and (not GPUdb.valid_json( record )):
                raise GPUdbException( "Input parameter 'record' is not a valid JSON record" )
            record_is_json = True

        if not isinstance(record, (list, GPUdbRecord, collections.OrderedDict, Record)) and not record_is_json:
            raise GPUdbException( "Input parameter 'record' must be a list, dict, OrderedDict, GPUdbRecord, Record, "
                                  "or valid JSON; given %s" % str(type(record)) )

        if record_encoding.lower() not in ("json", "binary"):
            raise GPUdbException( "Input parameter 'record_encoding' must be "
                                  "one of ['json', 'binary']; given '%s'" % record_encoding )

        # Build the primary and/or shard key(s) for this record
        primary_key = None
        shard_key   = None

        if not self.json_ingestion:
            # Build the primary key
            if self.primary_key_builder:
                primary_key = self.primary_key_builder.build( record )

            # Build the shard key
            if self.shard_key_builder:
                shard_key = self.shard_key_builder.build( record )
        # end if not self.json_ingestion

        # Get the index of the worker to be used.  Note that the random picks
        # must choose among the live ranks only; num_ranks includes the empty
        # slots kept for removed ranks.
        if self.json_ingestion:
            worker_index = self.__get_random_worker_index()
        else:
            if self.use_head_node:
                # The worker list is the head node's own single-entry list in
                # this case; see the note where use_head_node is set
                worker_index = 0
            elif (not shard_key):
                worker_index = self.__get_random_worker_index()
            elif (self.routing_table is None):
                # No shard mapping, and the client never reached the database:
                # the worker queue update returns False rather than raising on a
                # connection failure, so None means the request did not get
                # through.  That is an ENVIRONMENTAL fault.  Try once more --
                # the database may have come back since this ingestor was
                # constructed -- then fall back rather than fail.
                self.__update_worker_queues( self.num_cluster_switches )

                if self.routing_table:
                    worker_index = shard_key.route( self.routing_table )
                elif (self.routing_table is not None):
                    # The database ANSWERED and supplied an empty shard map.  That
                    # is not the environmental case above: routing asked the
                    # database for what it needs and the database had nothing to
                    # give.  Falling back here would hide a server failure behind
                    # inserts that appear to work, so report it instead.
                    raise GPUdbException( "The database supplied an empty shard "
                                          "mapping for table '{}'; cannot route "
                                          "by shard key"
                                          "".format( self.table_name ) )
                else:
                    # Still nothing.  Multi-head is an optimization, not a
                    # requirement: the head node accepts records for any shard
                    # and distributes them itself.  Fall back to it rather than
                    # failing the insert outright, and rather than routing
                    # blind to worker index 0 -- which in a multi-head worker
                    # list is the first worker rank, not the head node, so
                    # every record would quietly pile onto one rank.
                    self.__log_warn( "No shard mapping is available for table "
                                     "'{}'; falling back to the head node for "
                                     "this ingestor".format( self.table_name ) )
                    # ORDER IS LOAD-BEARING: set the flag BEFORE rebuilding.
                    # The rebuild both (a) reads use_head_node to decide which
                    # worker list to construct, and (b) drains the per-rank
                    # queues and re-inserts those records through
                    # insert_records(), re-entering this method while we are
                    # still inside it.  With the flag already set, those records
                    # take the head-node branch above; set it afterwards and they
                    # would recurse straight back into this one.
                    self._shard_map_fallback = True
                    self.use_head_node = True
                    self.__reconstruct_worker_queues_and_requeue_records()
                    # Post-condition, asserted rather than assumed.  The rebuild
                    # no-ops and returns False when the new worker list compares
                    # equal to the old one, which is safe here only because that
                    # can mean the list was ALREADY head-node-only.  If it were
                    # ever reached with the multi-head list still in place,
                    # worker index 0 would be the first worker rank -- the exact
                    # misroute this branch exists to prevent, and it would be
                    # silent, since that rank is a live worker the guard would
                    # happily hand back.
                    if ( (len( self.worker_queues ) != 1)
                         or (self.worker_queues[0] is None) ):
                        raise GPUdbException( "Could not fall back to the head "
                                              "node for table '{}': the worker "
                                              "queues are still the multi-head "
                                              "list ({} slots)"
                                              "".format( self.table_name,
                                                         len( self.worker_queues ) ) )
                    worker_index = 0
            elif (not self.routing_table):
                # The database ANSWERED and supplied an empty shard map.  That
                # is not the environmental case above: routing asked the
                # database for what it needs and the database had nothing to
                # give.  Falling back here would hide a server failure behind
                # inserts that appear to work, so report it instead.
                raise GPUdbException( "The database supplied an empty shard "
                                      "mapping for table '{}'; cannot route "
                                      "by shard key"
                                      "".format( self.table_name ) )
            else:
                # Use the routing table and the shard key to find the right worker
                worker_index = shard_key.route( self.routing_table )
        # end if-else

        # Log which rank this record is going to at the trace level.  Note that
        # since string interpolation takes a demonstrably large time (proved via
        # benchmarking), we need to first check if the log level is on.  That
        # way, we only create the interpolated string when it will be used.
        if self.__is_log_level_trace_enabled():
            self.__log_trace( "Record {} going to worker rank with index {}"
                              "".format( str(record), worker_index ) )
        # end if

        # Get the worker; this validates the index against both the end of the
        # worker list and the empty slots left behind by removed ranks
        worker_queue = self.__get_worker_queue( worker_index )

        # Insert the record for the worker queue
        queue = worker_queue.insert( record, primary_key )

        # Flush, if necessary (when the worker queue returns a non-empty queue)
        if queue:
            return self.__flush( queue, worker_queue.get_url(), is_data_encoded = is_data_encoded )
        else:
            return None
    # end insert_record


    def insert_records( self, records, record_encoding = "binary",
                        is_data_encoded = True ) -> Optional[AttrDict]:
        """Queues a list of records for insertion into GPUdb. If any queue
        reaches the :meth:`batch size <get_batch_size>`, all records in that
        queue will be inserted into GPUdb before the method returns. If an error
        occurs while inserting the queued records, the records will no longer be
        in that queue nor in GPUdb; catch :class:`InsertionException` to get the
        list of records that were being inserted (including any from the queue
        in question and any remaining in the list not yet queued) if needed (for
        example, to retry). Note that depending on the number of records,
        multiple calls to GPUdb may occur.

        Parameters:
            records (list, dict, collections.OrderedDict, :class:`gpudb.GPUdbRecord`, Record, or JSON)
                The record(s) to insert.

            record_encoding (str)
                The encoding to use for the insertion.  Allowed values are:

                * ``binary``
                * ``json``

                The default value is ``binary``.

            is_data_encoded (bool)
                Indicates if the data has already been encoded (so that we don't
                do double encoding).  Use ONLY if the data has already been
                encoded.  Default is True.

        Raises:
            :class:`InsertionException`
                If an error occurs while inserting
        """
        if not records:
            return None  # nothing to do!

        # If a single record is provided, promote it to a list
        records = records if isinstance( records, list ) else [ records ]

        if record_encoding not in ("json", "binary"):
            raise GPUdbException( "Input parameter 'record_encoding' must be "
                                  "one of ['json', 'binary']; given '%s'"
                                  % record_encoding )

        if not isinstance( is_data_encoded, bool ):
            raise GPUdbException( "Input parameter 'is_data_encoded' must be "
                                  "boolean; given '{}'"
                                  "".format( str(type( is_data_encoded )) ) )
        insert_records_response: Optional[AttrDict] = None
        for i, record in enumerate( records ):
            try:
                response = self.insert_record( record, record_encoding,
                                    is_data_encoded = is_data_encoded )
                if response:
                    insert_records_response = self.__merge_responses( insert_records_response, response )

            except InsertionException as e:
                # Add the records not yet queued, which could not be inserted
                # either.  This record is the one whose queue was being
                # flushed, so it is among the failed records already; adding
                # from its position by index() repeated it, and found the first
                # record equal to it, not it.
                e.records = list( e.get_records() ) + records[ i + 1 : ]

                raise
            # done handling the error case
        return insert_records_response
    # end insert_records




    def __merge_responses( self, total, response ):
        """Adds an insertion response to the running total of the responses
        of an insert_records() or flush() call, returning the total.  A JSON
        response is the server's whole JSON reply, with its counts under
        'data' and no timing; merging it as a binary one raised a KeyError
        once a second queue was flushed.
        """
        resp_dict = response if isinstance( response, AttrDict ) else _Util.json_to_attrdict( response )
        if not total:
            return resp_dict

        if self.json_ingestion:
            for count in ( C._count_inserted, C._count_updated, "count_skipped" ):
                if count in resp_dict[ "data" ]:
                    total[ "data" ][ count ] = total[ "data" ].get( count, 0 ) + resp_dict[ "data" ][ count ]
            return total

        # Update the cumulative response dict
        if 'duration' in total:
            total['duration'] += resp_dict['status_info']['response_time']
        else:
            total['duration'] = resp_dict['status_info']['response_time']
        total[C._count_inserted] += resp_dict[C._count_inserted]
        total[C._count_updated] += resp_dict[C._count_updated]
        return total
    # end __merge_responses


    def flush( self, forced_flush = True, is_data_encoded = True ) -> Optional[AttrDict]:
        """Ensures that any queued records are inserted into GPUdb. If an error
        occurs while inserting the records from any queue, the records will no
        longer be in that queue nor in GPUdb; catch :class:`InsertionException`
        to get the list of records that were being inserted if needed (for
        example, to retry). Other queues may also still contain unflushed
        records if this occurs.

        Parameters:
            forced_flush (bool)
                Boolean flag indicating whether a user invoked this method or
                an internal method called it.

            is_data_encoded (bool)
                Indicates if the data has already been encoded (so that we don't
                do double encoding).  Use ONLY if the data has already been
                encoded.  Default is True.

        Raises:
            :class:`InsertionException`
                If an error occurs while inserting records.

            :class:`GPUdbException`
                If the ingestor has been closed (:meth:`close`).
        """
        # A closed ingestor has nothing to flush: close() emptied its queues,
        # and it takes no more records
        if self.__closed:
            raise GPUdbException( "This GPUdbIngestor, for table '{}', is closed; it cannot be "
                                  "flushed".format( self.table_name ) )

        return self.__flush_queues( forced_flush, is_data_encoded )
    # end flush


    def __flush_queues( self, forced_flush = True, is_data_encoded = True, every_queue = False ):
        """Flushes the queues, stopping at the first whose batch fails--its
        InsertionException raised, the later queues left as they are--or, with
        every_queue, flushing them all, then raising the first failure's
        InsertionException, carrying the records of every batch that failed.
        """
        insert_records_response: Optional[AttrDict] = None
        failure = None

        for worker in self.worker_queues:
            if not worker:
                continue # skipping empty workers

            queue = worker.flush()

            if len(queue) > 0:
                # Actually insert the records
                try:
                    response = self.__flush( queue, worker.get_url(), forced_flush = forced_flush,
                                  is_data_encoded = is_data_encoded )
                except InsertionException as ex:
                    if not every_queue:
                        raise
                    if failure is None:
                        failure = ex
                    else:
                        failure.records = list( failure.get_records() ) + list( ex.get_records() )
                    continue
                if response:
                    insert_records_response = self.__merge_responses( insert_records_response, response )

        if failure is not None:
            raise failure
        return insert_records_response
    # end __flush_queues


    def close( self ):
        """Flushes the queued records and closes the ingestor, which then
        takes no more and cannot be flushed.  Leaving a ``with`` block calls
        it.  Closing
        a closed ingestor does nothing.

        Every queue is flushed, even after one fails, since nothing could
        flush it later.  The ingestor is closed whether or not the flush
        succeeds; if it fails, the :class:`InsertionException` of the first
        batch to fail is raised, carrying the records of every batch that
        failed.

        Example
        ::

            with GPUdbIngestor( db, table_name, record_type, batch_size ) as ingestor:
                for record in records:
                    ingestor.insert_record( record )
            # Every record is flushed here

        Returns:
            As :meth:`flush`: the merged response of the batches flushed, or
            None if none was queued (or the ingestor was closed).

        Raises:
            :class:`InsertionException`
                If a batch could not be inserted.
        """
        if self.__closed:
            return None
        try:
            return self.__flush_queues( every_queue = True )
        finally:
            self.__closed = True
    # end close


    @property
    def closed( self ):
        """Whether the ingestor has been closed (:meth:`close`)."""
        return self.__closed


    def __enter__( self ):
        return self


    def __exit__( self, exc_type, exc_value, traceback ):
        """Closes the ingestor, flushing its records, even if the block
        raised; a failure to flush
        then is logged, so as not to take the place of the block's error.
        """
        if exc_type is None:
            self.close()
            return False
        try:
            self.close()
        except Exception as ex:
            self.__log_error( "Could not flush the queued records on closing, after an "
                              "error in the 'with' block: {}".format( GPUdbException.stringify_exception( ex ) ) )
        return False
    # end __exit__


    def __insert_records_to_url( self, url = None, data = None,
                                 encoding = None, options = None,
                                 retries = None ) -> Union[str, AttrDict]:
        """Makes an /insert/records call to the given URL using the internally
        stored :class:`GPUdb` object.  The returns value is the same as
        :meth:`GPUdb.insert_records`.  `retries` is the batch's budget of
        re-sends to that URL, spent by the connection.
        """
        if options is None:
            options = {}
        response: Union[str, AttrDict] = None

        if not self.json_ingestion:
            data = data if isinstance( data, list ) else ( [] if (data is None) else [ data ] )
            assert isinstance( encoding, (basestring, type( None ))), "__insert_records_to_url(): Argument 'encoding' must be (one) of type(s) '(basestring, type( None ))'; given %s" % type( encoding ).__name__
            assert isinstance( options, (dict)), "__insert_records_to_url(): Argument 'options' must be (one) of type(s) '(dict)'; given %s" % type( options ).__name__

            obj = {}
            obj['table_name'] = self.table_name
            obj['list_encoding'] = encoding
            obj['options'] = self.gpudb._GPUdb__sanitize_dicts( options )

            record_type = self.record_type.record_type
            if (encoding == 'binary'):
                # Convert the objects to proper Records
                use_object_array, data = _Util.convert_binary_data_to_cext_records( self.gpudb,
                                                                                    self.table_name,
                                                                                    data,
                                                                                    record_type )

                if use_object_array:
                    # First tuple element must be a RecordType or a Schema from the c-extension
                    obj['list'] = (data[0].type, data) if data else ()
                else: # use avro-encoded bytes for the data
                    obj['list'] = data

                obj['list_str'] = []
            else:
                obj['list_str'] = data
                obj['list'] = () # needs a tuple for the c-extension
                use_object_array = True
            # end if


            if use_object_array:
                response = self.gpudb._GPUdb__submit_request( '/insert/records', obj,
                                                              url = url,
                                                              convert_to_attr_dict = True,
                                                              get_req_cext = True,
                                                              retries = retries )
            else:
                response = self.gpudb._GPUdb__submit_request( '/insert/records', obj,
                                                              url = url,
                                                              convert_to_attr_dict = True,
                                                              retries = retries )
        else:
            # To the rank the records were queued for; they used to go to the
            # head node, whatever the queue
            endpoint = "/insert/records/json?" + urlencode(
                    dict( self.gpudb._GPUdb__sanitize_dicts( options ), table_name = self.table_name ) )
            response = self.gpudb._GPUdb__submit_request_json( endpoint, data, url = url,
                                                               retries = retries )

        return response
    # end __insert_records_to_url


    def __reroute( self, queue, record_encoding, is_data_encoded, forced_flush ):
        """Route a batch's records afresh, through the worker queues as they
        now stand, after the cluster or the shard mapping has changed; and
        flush them too if a flush was asked for.
        """
        self.__log_debug( "Re-routing {} records".format( len( queue ) ) )
        resp = self.insert_records( queue,
                                    record_encoding = record_encoding,
                                    is_data_encoded = is_data_encoded )

        # If the user intends a forceful flush, i.e. the public flush() was
        # invoked, then make sure that the records get flushed
        if forced_flush:
            flush_resp = self.flush( forced_flush = forced_flush,
                                     is_data_encoded = is_data_encoded )
            if flush_resp and isinstance( flush_resp, AttrDict ):
                if resp:
                    resp.update( flush_resp )
                else:
                    resp = flush_resp
        # end if

        return resp
    # end __reroute


    @_one_ring_trip
    def __flush( self, queue, worker_url,
                 forced_flush = False,
                 record_encoding = "binary",
                 is_data_encoded = True ) -> Union[AttrDict, None, str]:
        """Internal method to flush--actually insert--the records to GPUdb.

        The batch is the operation that makes one trip round the HA ring
        (see :func:`_one_ring_trip`):  the trip begins when the batch is
        first sent, and the flushes of its records routed afresh after a
        fail-over, made from inside this call, share it.  The next batch of
        the same insert or flush begins its own, so that a long ingest fails
        over as often as its batches need.

        Parameters:
            queue (list)
                List of records to insert

            worker_url (str)
                The URL to the GPUdb server to which to send the records.

            forced_flush (bool)
                If True, then somebody intends to forcefully flush the given
                records.  Default value is False.

            record_encoding (str)
                The encoding to use for the insertion.  Allowed values are:

                * 'binary'
                * 'json'

                The default values is 'binary'.

            is_data_encoded (bool)
                Indicates if the data has already been encoded (so that we don't
                do double encoding).  Use ONLY if the data has already been
                encoded.  Default is True.
        """
        if not queue:
            return None  # nothing to do

        if record_encoding.lower() not in ("json", "binary"):
            raise GPUdbException( "Input parameter 'record_encoding' must be "
                                  "one of ['json', 'binary']; given '%s'" % record_encoding )

        try:
            if not self.json_ingestion:
                # Encode the data, if necessary
                if not is_data_encoded:
                    encoded_data = self.__encode_data_for_insertion( queue,
                                                                     record_encoding = record_encoding )
                else:
                    # The data is already encoded
                    encoded_data = queue
            else:
                encoded_data = GPUdb.convert_json_list_to_json_array(queue)
            # end if

            while True:
                # The db client may have moved to another cluster since the
                # worker queues were built -- failed back to its primary, which
                # does not count as a cluster switch, or failed over by another
                # object sharing it -- and these records were routed for the
                # old one's workers.  If so, route them afresh.
                if self.__is_on_another_cluster():
                    self.__update_worker_queues( self.num_cluster_switches )
                    if not self.__is_on_another_cluster():
                        return self.__reroute( queue, record_encoding, is_data_encoded, forced_flush )
                # end if

                # An object on the head node for want of usable worker ranks
                # follows the cluster's later verdict:  a probe since these
                # queues were built -- an arrival's, or one a shard-mapping
                # change forced -- may have found the ranks answering.  Rebuilt
                # on that before the batch goes, and the records routed to the
                # ranks afresh.
                if self.__worker_ranks_may_be_usable_again():
                    self.__update_worker_queues( self.num_cluster_switches )
                    if not self.use_head_node:
                        return self.__reroute( queue, record_encoding, is_data_encoded, forced_flush )
                # end if

                # Save a snapshot of the state of the object pre-insertion attempt
                insertion_attempt_timestamp = time.time()
                curr_url = self.__curr_head_node_url
                current_count_cluster_switches = self.num_cluster_switches

                # The batch's budget of re-sends to this server:  the
                # ingestor's own count, and that alone.  The connection makes
                # the re-sends, and makes one after a failure that leaves the
                # first copy's outcome unknown only where a second copy is
                # harmless:  for a table with a primary key, in which the
                # server skips the records the first copy stored.  The table's
                # own key, not the one the caller's record type claims.
                retries = _retry_rules.RequestRetries( self.__retry_count,
                                                       repeatable = self.table_has_primary_key )

                try:
                    self.__log_debug( "Sending {} records to {}"
                                      "".format( len(queue), worker_url ) )

                    # # Note: The following debug is for developer debugging **ONLY**.
                    # #       NEVER have this checked in uncommented since it will
                    # #       slow down everything by printing the whole queue!
                    # self.__log_debug( "Inserting records: {}".format( queue) )

                    url = GPUdb.URL( worker_url )
                    insert_rsp =  self.__insert_records_to_url( url = url,
                                                                data = encoded_data,
                                                                encoding = record_encoding,
                                                                options = self.options,
                                                                retries = retries )

                    # Throw an error if there was any problem (the exception
                    # blocks will handle retrying)
                    if not self.json_ingestion:
                        if not insert_rsp.is_ok():
                            raise GPUdbException( insert_rsp.get_error_msg() )
                        # end if

                        # Update the insert and update counts
                        self.count_inserted += insert_rsp[ C._count_inserted ]
                        self.count_updated  += insert_rsp[ C._count_updated  ]

                        # Keep this batch's record errors and warnings
                        self.__gather_errors( insert_rsp.info, queue, worker_url,
                                              retries.uncertain_failure )

                        # Check if shard re-balancing is under way at the server; if so,
                        # we need to update the shard mapping
                        if ( (C._data_rerouted in insert_rsp.info)
                             and (insert_rsp.info[ C._data_rerouted ] ==  C._true) ) :

                            self.__update_worker_queues( current_count_cluster_switches )
                        # end inner if
                        return insert_rsp  # AttrDict
                        # break # out of the while loop
                    else:
                        # response is in JSON format
                        resp = json.loads(insert_rsp)
                        if resp['status'].upper() == 'ERROR':
                            error_message = resp['message']
                            raise GPUdbException(error_message)

                        if resp['status'].upper() == 'OK':
                            self.count_inserted += resp['data'][C._count_inserted]
                            self.count_updated += resp['data'][C._count_updated]
                            self.__gather_errors( resp['data'].get( C._info ), queue, worker_url,
                                                  retries.uncertain_failure )

                        return insert_rsp  # str
                        # break

                except GPUdbUnauthorizedAccessException as ex:
                    # Any permission related problem should get propagated
                    self.__log_debug( "Caught GPUdb UNAUTHORIZED exception: "
                                      "{}".format( str(ex) ) )
                    raise
                except Exception as ex:
                    ex_str = GPUdbException.stringify_exception( ex )

                    if not _is_connection_failure( ex ):
                        # The server refused the batch.  Resent as it is, it
                        # would be refused again, so it is not retried;
                        # unless the shard mapping has changed since it
                        # was sent (a rebalance), when its records are routed
                        # afresh
                        self.__log_debug( "Insertion refused: {}".format( ex_str ) )
                        updated_worker_queues = self.__update_worker_queues( current_count_cluster_switches )
                        if ( updated_worker_queues
                             or ( (self._shard_update_time is not None)
                                  and (insertion_attempt_timestamp < self._shard_update_time) ) ):
                            return self.__reroute( queue, record_encoding, is_data_encoded, forced_flush )

                        raise InsertionException( ex_str, queue, url = worker_url )
                    # end if

                    # A connection failure.  The connection has already sent
                    # the batch again to this server as often as the retry
                    # rules and the batch's budget allow, so that a brief
                    # network problem does not fail the ingest, or fail it
                    # over; there is no second round of re-sends here.  Fail
                    # over, if there is anywhere to go.
                    if self.gpudb.ha_ring_size <= 1:
                        raise InsertionException( "Insertion failed; ran out of retries: {}"
                                                  "".format( ex_str ), queue, url = worker_url )

                    # The fail-over is counted against the batch's ring
                    # trip, begun when the batch was first sent:  its records
                    # routed afresh are flushed from inside this call, and
                    # were their fail-overs counted from there, an ingest
                    # facing a ring where every cluster fails the batch while
                    # reporting itself running would go round it without end
                    trip = _ring_trip_of( self )
                    trip.met( "{} (sending to {}): {}".format( str( curr_url ), worker_url, ex_str ) )

                    self.__log_debug( "Connection failure ({}) after {} re-send(s), so failing "
                                      "over".format( ex_str, retries.resends ) )
                    try:
                        self.__force_failover( curr_url, trip )
                    except GPUdbException as ex2:
                        # The operation has tried every cluster; let the user
                        # know, with the causes met on each in the order met,
                        # and which records could not be inserted
                        raise InsertionException( "{}.  Causes met on the clusters tried, the first "
                                                  "first: {}".format( str( ex2 ), trip.causes_met() ),
                                                  queue, url = worker_url )
                    # end try

                    # Route the records to the new cluster's workers, where
                    # they get a fresh budget
                    try:
                        self.__update_worker_queues( current_count_cluster_switches )
                        routing_failure = _operation_of( self ).routing_failure
                    except GPUdbException as ex3:
                        if not _is_connection_failure( ex3 ):
                            raise
                        routing_failure = str( ex3 )
                    # end try

                    # Without the shard mapping of the cluster failed over to
                    # there are no queues of its own to route the records to,
                    # and the ones held are the failed cluster's.  The read of
                    # the mapping went round what was left of the ring, as a
                    # request through the connection does, so every cluster
                    # has been tried:  report, rather than send the batch back
                    # to the cluster that failed it.
                    if routing_failure is not None:
                        trip.met( "reading the shard mapping after failing over: {}"
                                  "".format( routing_failure ) )
                        raise InsertionException( "Insertion failed; the records could not be routed "
                                                  "on a cluster failed over to.  Causes met on the "
                                                  "clusters tried, the first first: {}"
                                                  "".format( trip.causes_met() ),
                                                  queue, url = worker_url )
                    return self.__reroute( queue, record_encoding, is_data_encoded, forced_flush )
                # end inner try
            # end while
        except InsertionException:
            raise
        except Exception as ex:
            traceback_msg = "".join( traceback.format_exception( sys.exc_info()[0],
                                                                 sys.exc_info()[1],
                                                                 sys.exc_info()[2] ) )
            self.__log_debug( "Got stack trace: {}".format( traceback_msg ) )
            raise InsertionException( GPUdbException.stringify_exception( ex ),
                                      queue, url = worker_url )
        # end outer try
    # end __flush


# end class GPUdbIngestor




class RecordRetriever:
    """Retrieves records from all worker ranks directly.  If multi-head
    retrieval is not set up, then automatically retrieves records from the
    head node.
    """

    # See the matching note in GPUdbIngestor
    _shard_map_fallback       = False
    _supplied_worker_list_for = None


    def __init__( self,
                  gpudb,
                  table_name,
                  record_type: GPUdbRecordType,
                  workers = None,
                  is_table_replicated = None,
                  options = None ):
        """Initializes the RecordRetriever instance.

        Parameters:
            gpudb (:class:`gpudb.GPUdb`)
                The client handle through which the retrieval process
                is to be conducted.
            table_name (str)
                The name of the table from which records will be fetched.
                Must be an existing table.
            record_type (:class:`gpudb.GPUdbRecordType`)
                The type for the records which will be retrieved; must match
                the type of the given table.
            workers (:class:`GPUdbWorkerList`)
                Optional parameter.  A list of GPUdb worker rank addresses.
            is_table_replicated (bool)
                Optional boolean flag indicating whether the table is
                replicated.  Lookups on a replicated table go to a worker rank
                -- any one, as each holds the whole table.  None, the
                default, finds it out from the table (False if the table
                cannot be shown).

            options (dict of str to str)
                Optional parameter.  ``/get/records`` options for every lookup
                of this retriever; those given to
                a lookup are layered over them.  See :attr:`options`.
        """

        # Validate input parameter 'gpudb'
        if not isinstance(gpudb, GPUdb):
            raise GPUdbException( "Parameter 'gpudb' must be of "
                                  "type GPUdb; given %s"
                                  % str( type( gpudb ) ) )
        # Validate input parameter 'table_name'
        if not isinstance(table_name, basestring):
            raise GPUdbException( "Parameter 'table_name' must be a"
                                  "string; given %s"
                                  % str( type( table_name ) ) )
        # Validate input parameter 'record_type'
        if not isinstance( record_type, GPUdbRecordType ):
            raise GPUdbException( "Parameter 'record_type' must be of "
                                  "type GPUdbRecordType; given %s"
                                  % str( type( record_type ) ) )
        # Validate input parameter 'workers'
        if (workers and not isinstance(workers, GPUdbWorkerList)):
            raise GPUdbException( "Parameter 'workers' must be of type "
                                  "GPUdbWorkerList; given %s"
                                  % str( type( workers ) ) )
        # Validate input parameter 'is_table_replicated'
        if not isinstance( is_table_replicated, (bool, type(None)) ):
            raise GPUdbException( "Parameter 'is_table_replicated' must be of type "
                                  "a boolean value, or None; given %s"
                                  % str( type( is_table_replicated ) ) )
        if not isinstance( options, (dict, type(None)) ):
            raise GPUdbException( "Parameter 'options' must be a dict, or None; "
                                  "given %s" % str( type( options ) ) )

        # This instance's own logger, so that setting it for one instance
        # doesn't set it for ALL instances after that change (even if it is
        # outside of the scope of the first instance whose log level was
        # changed); unregistered, so that it goes when the instance does
        self.log = _ObjectLogger( "gpudb.RecordRetriever_instance_" + str( uuid.uuid4() ) )

        # The ring trip of the operation in progress on each thread (see
        # _one_ring_trip)
        self._operation = threading.local()

        if (gpudb.logging_level):
            self.log.setLevel(gpudb.logging_level)

        # Save the parameter values
        self.gpudb       = gpudb
        self.table_name  = table_name
        self.record_type: GPUdbRecordType = record_type
        self.worker_list = workers
        self.__options   = dict( options or {} )
        if is_table_replicated is None:
            is_table_replicated = self.__is_replicated( gpudb, table_name )
        self.is_table_replicated = is_table_replicated

        # Keep track of the current head node being used
        self.__curr_head_node_url = self.gpudb.get_url( stringified = False )

        # Keep track of how many times the db client has switched HA clusters
        # in order to decide later if it's time to update the worker queues
        self.num_cluster_switches = self.gpudb.get_num_cluster_switches()

        # Mixed into the choice of rank for a one-call read on a replicated
        # table, so that one expression is spread over the ranks by retriever
        # while this retriever's calls with it stay on one rank
        self.__rank_salt = random.getrandbits( 32 )

        # Create the shard key builder
        self.shard_key_builder = _RecordKeyBuilder( self.record_type )

        # If no shard columns, then check if there are primary keys
        if not self.shard_key_builder.has_key():
            self.shard_key_builder = _RecordKeyBuilder( self.record_type,
                                                        is_primary_key = True )
        if not self.shard_key_builder.has_key():
            self.shard_key_builder = None


        # Set up the worker queues
        # ------------------------


        # Whether the caller handed us the worker list.  A list built here is
        # built knowing whether the head node is the one to be used; a
        # caller-supplied one is not, which matters below.
        worker_list_was_supplied = (self.worker_list is not None)

        # Whether this object went to the head node because no shard mapping
        # could be read.  Kept apart from what the caller asked for:  it is a
        # fact about the cluster the connection was on, and ends when a shard
        # mapping is read again, on that cluster or a later one.
        self._shard_map_fallback = False

        # If no worker URLs are provided, get them from the server.  A
        # replicated table's lookups go to a worker rank too.
        if not self.worker_list:
            self.worker_list = GPUdbWorkerList( self.gpudb,
                                                use_head_node_only = self.gpudb.disable_auto_discovery )

        # Very important to know if multi-head IO is actually enabled
        # at the server
        self.is_multihead_enabled = self.worker_list.is_multihead_enabled()
        # The snapshot this object's worker list was built from; compared
        # by identity to notice a failover, a fail-back or a re-probe
        self.last_multihead_snapshot = self.gpudb._get_current_multihead_snapshot()

        # Flag for whether to use sharding or not
        # A caller-supplied list built with use_head_node_only is a deliberate
        # request for head-node routing, and is honored as one.  It is not
        # implied by is_multihead_enabled, which reports the SERVER's flag.
        self._head_node_requested = ( self.worker_list.use_head_node_only
                                      or self.gpudb.disable_auto_discovery )
        # What was asked for, kept apart from what was found; see the
        # matching note in GPUdbIngestor
        self.use_head_node = ( self._head_node_requested
                               or self._shard_map_fallback
                               or (not self.is_multihead_enabled) )

        # A multi-head worker list holds the worker ranks *only* -- rank 0 is
        # deliberately skipped while the list is built -- so its index 0 is
        # rank 1, not the head node.  When the head node is the one to be used,
        # the list must therefore be the head node's own single-entry list, or
        # the worker index of 0 used for that case below would quietly send
        # every such record to rank 1 instead.  A list built just above already
        # honors this; one supplied by the caller was built without knowing
        # this object's decision, so re-derive it.  Mirrors what the worker
        # queue reconstruction already does.
        if (self.use_head_node and worker_list_was_supplied):
            self.__log_debug( "Head node is to be used; re-deriving the "
                              "caller-supplied worker list as head-node-only" )
            self.worker_list = GPUdbWorkerList( self.gpudb, use_head_node_only = True )
        # end if

        # A worker list the caller supplied is the caller's:  it is left as
        # it is by a rebuild that finds the cluster as it was when the list
        # was supplied, and replaced by the connection's own once the
        # connection is on another cluster, or the cluster's ranks or their
        # addresses have changed, or multi-head can no longer be used there.
        self._supplied_worker_list_for = (
            _cluster_answer( self.gpudb,
                             (getattr( self.worker_list, "multihead_snapshot", None )
                              or self.last_multihead_snapshot) )
            if (worker_list_was_supplied and (not self.use_head_node))
            else None )

        # Create worker queues per worker URL
        self.worker_queues = []
        for worker in self.worker_list.get_worker_urls():
            # Handle removed ranks
            if not worker:
                self.worker_queues.append( None )
                continue

            try:
                wq = _WorkerQueue( worker,
                                   capacity = 1 ) # using one for now..........
                self.worker_queues.append( wq )
            except Exception as ex:
                raise GPUdbException( GPUdbException.stringify_exception( ex ) )
        # end loop over workers

        # Get the number of workers
        if not self.worker_list:
            self.num_ranks = 1
        else:
            self.num_ranks = len( self.worker_list.get_worker_urls() )

        self.routing_table = None
        self._shard_version = None
        self._shard_update_time = None
        if ( self.is_multihead_enabled
             and self.shard_key_builder ):

            # Since it's the first time, there's no need to "REconstruct"
            # the queues
            self.__update_worker_queues( self.num_cluster_switches,
                                         do_reconstruct_worker_queues = False )
        # end if
    # end RecordRetriever __init__


    @staticmethod
    def __is_replicated( gpudb, table_name ):
        """Whether the table is replicated; False if the table cannot be
        shown (it may not exist yet).
        """
        try:
            # The client's own read:  sent again after a failure that leaves its outcome unknown
            with GPUdb._own_read():
                response = gpudb.show_table( table_name, options = {} )
            return ( response.is_ok()
                     and bool( response[ C._table_descriptions ] )
                     and (C._replicated in response[ C._table_descriptions ][0]) )
        except Exception:
            return False
    # end __is_replicated


    @property
    def options( self ):
        """The ``/get/records`` options of every lookup of this retriever (a
        copy); those given to a lookup are
        layered over them, and the lookup's own expression over both.
        """
        return dict( self.__options )

    @options.setter
    def options( self, value ):
        """Sets the options of every lookup."""
        if not isinstance( value, (dict, type(None)) ):
            raise GPUdbException( "Property 'options' must be a dict, or None; "
                                  "given %s" % str( type( value ) ) )
        self.__options = dict( value or {} )


    def __is_log_level_trace_enabled( self ):
        """Returns whether the trace log level is enabled.  This is
        often required when we need to log messages very judiciously.
        Since string concatenation takes a long time, we don't want to
        create the log message if trace level is not enabled.
        """
        return self.log.isEnabledFor( logging.TRACE )
    # end __is_log_level_trace_enabled


    def __log_debug( self, message ):
        if not self.log.isEnabledFor( logging.DEBUG ):
            # No-op if debug is not enabled.  This is important
            # because the inspect module is a time killer!
            return
        # end if

        # Get calling method's information from the stack
        stack = inspect.stack()
        # stack[1] gives the previous/calling function
        filename = stack[1][1].split("/")[-1]
        ln       = stack[1][2]
        func     = stack[1][3]

        self.log.debug( "[RecordRetriever]::{fn}::{line}::{func}]  {msg}"
                        "".format( fn = filename,
                                   func = func, line = ln,
                                   msg = message ) )
    # end __debug

    def __log_trace( self, message ):
        if not self.log.isEnabledFor( logging.TRACE ):
            # No-op if trace is not enabled.  This is important
            # because the inspect module is a time killer!
            return
        # end if

        # Get calling method's information from the stack
        stack = inspect.stack()
        # stack[1] gives the previous/calling function
        filename = stack[1][1].split("/")[-1]
        ln       = stack[1][2]
        func     = stack[1][3]

        self.log.trace( "[RecordRetriever]::{fn}::{line}::{func}]  {msg}"
                        "".format( fn = filename,
                                   func = func, line = ln,
                                   msg = message ) )
    # end __log_trace

    def __log_warn( self, message ):
        self.log.warning( "[RecordRetriever] {}".format( message ) )
    # end __log_warn

    def __log_info( self, message ):
        self.log.info( "[RecordRetriever] {}".format( message ) )
    # end __log_info

    def __log_error( self, message ):
        self.log.error( "[RecordRetriever] {}".format( message ) )
    # end __log_error


    def __force_failover( self, old_url, trip ):
        """Force a high-availability cluster failover.  The connection
        switches to the
        next usable cluster and probes it for multi-head on arrival (see
        :meth:`GPUdb._probe_current_cluster_multihead`), so there is nothing
        left to check here: the cluster is usable through its head node
        whatever its workers answered, and the next rebuild of the worker
        list adopts what the probe found.

        Parameters:
            old_url (str or :class:`GPUdb.URL`)
                The head node URL of the currently active cluster.
            trip (:class:`GPUdb._RingTrip`)
                The ring trip of the lookup the failure belongs to, which
                bounds the fail-overs made for it.

        Returns:
            Whether the head node URL changed.

        Raises:
            GPUdbException if a successful failover could not be achieved.
        """
        self.__log_debug( "Forced failover begin..." )
        self.gpudb._GPUdb__switch_url( old_url, trip )
        curr_url = self.gpudb.get_url( stringified = False )
        did_switch_url = (curr_url != old_url)
        self.__curr_head_node_url = curr_url
        self.num_cluster_switches = self.gpudb.get_num_cluster_switches()
        self.__log_debug( "Did we actually switch the URL? {}".format( did_switch_url ) )
        return did_switch_url
    # end __force_failover



    def __is_on_another_cluster( self ):
        """Whether the db client's current cluster is no longer the one the
        worker list was built for.  A failback does not count as a cluster
        switch, so this compares the head node URLs.
        """
        return str( self.__curr_head_node_url ) != str( self.gpudb.get_url( stringified = False ) )
    # end __is_on_another_cluster


    def __worker_ranks_may_be_usable_again( self ):
        """Whether this object looks records up through the head node for want
        of usable worker ranks -- not by the caller's request, and not for
        want of a shard mapping -- and the connection has probed the cluster
        again since the worker list was built.  The verdict it was built on may
        then have changed, so it is rebuilt first; without this an object
        kept to the head node until the client changed cluster.
        """
        if ( (not self.use_head_node) or self._head_node_requested or self._shard_map_fallback ):
            return False
        current = self.gpudb._get_current_multihead_snapshot()
        return (current is not None) and (current is not self.last_multihead_snapshot)
    # end __worker_ranks_may_be_usable_again


    def __update_worker_queues( self, count_cluster_switches,
                                do_reconstruct_worker_queues = True ):
        """Updates the shard mapping based on the latest cluster configuration.
        Optionally, also reconstructs the worker queues based on the new
        sharding.

        Note:  This needs to reconstruct the worker queues even in head
               node-only mode, as the get_records_by_key call will use the
               worker URL regardless of what mode it's in.  In head node-only
               mode, there will be one "worker" with the rank 0 URL.

        Parameters:
            count_cluster_switches (int)
                Integer keeping track of how many times inter-cluster failover
                has happened.
            do_reconstruct_worker_queues (bool)
                When True, the worker queues will be re-constructed based on
                the new cluster configuration.  The records that are already in
                the existing queues will be re-processed to be saved in the
                new queues.

        Returns:
            A boolean flag indicating if the shard mapping was updated.
        """

        # Whether the server reported a shard mapping change, which can move
        # rank addresses without moving the connection
        shard_mapping_changed = False
        # The connection failure that kept the shard mapping from being read,
        # for the operation in progress to report; None once it is read
        _operation_of( self ).routing_failure = None
        try:
            # Get the sharding assignment ranks
            # The client's own read:  sent again after a failure that leaves its outcome unknown
            with GPUdb._own_read():
                shard_info = self.gpudb.admin_show_shards()

            if not shard_info.is_ok():
                raise GPUdbException( shard_info.get_error_msg() )

            # Get the shard version
            new_shard_version = shard_info[ C._shard_version ]
            shard_mapping_changed = (self._shard_version != new_shard_version)

            # No-op if the shard version hasn't changed (and it's not the first time)
            if self._shard_version and (self._shard_version == new_shard_version):
                # Also check whether the connection moved to a different
                # cluster -- by failover, or by fail-back, which the switch
                # count does not show -- or re-probed this one, since this
                # object last built its worker list: the snapshot it built
                # from is then no longer the current one
                curr_snapshot = self.gpudb._get_current_multihead_snapshot()
                if curr_snapshot is self.last_multihead_snapshot:
                    self.__log_debug( "Same cluster and shard version" )

                    if do_reconstruct_worker_queues:
                        # The caller needs to know if we ended up updating the
                        # queues
                        return self.__reconstruct_worker_queues( False )
                    # end if

                    # Not appropriate to update worker queues; then no change
                    # has happened
                    self.__log_debug( "Returning false" )
                    return False # nothing to do
                # end if

                # Record the cluster now current, so the next call compares
                # against it rather than against the one left behind
                self.last_multihead_snapshot = curr_snapshot
                self.num_cluster_switches = self.gpudb.get_num_cluster_switches()
            # end if

            # Save the new shard version and also when we're updating the mapping
            self._shard_version = new_shard_version
            self._shard_update_time = time.time()

            # Subtract 1 from each value of the routing_table
            # (because the 1st worker rank is the 0th element in the worker list)
            self.routing_table = [(rank-1) for rank in shard_info[ C._shard_ranks ] ]
        except GPUdbException as ex:
            # Couldn't get the current shard assignment info; see if this is due
            # to cluster failure
            if ex.is_connection_failure():
                # Could not update the worker queues because we can't connect
                # to the database
                self.__log_debug( "Had connection failure: {}".format( str(ex) ) )
                _operation_of( self ).routing_failure = str( ex )

                return False
            else: # unknown error no handled here
                raise ex
            # end if
        # end except

        # If we get here, then we may have done a cluster failover during
        # /admin/show/shards; so update the current head node url & count of
        # cluster switches
        self.__curr_head_node_url = self.gpudb.get_url( stringified = False )
        self.num_cluster_switches = self.gpudb.get_num_cluster_switches()

        if do_reconstruct_worker_queues:
            # A shard mapping was read:  an object that had gone to the head
            # node for the want of one routes by it again
            if self.routing_table:
                self._shard_map_fallback = False
            self.__reconstruct_worker_queues( shard_mapping_changed )

        self.__log_debug( "Returning true" )
        return True # the shard mapping was updated indeed
    # end __update_worker_queues



    def __reconstruct_worker_queues( self, topology_may_have_moved = False ):
        """Based on a freshly fetched worker list, re-constructs the
        worker URLs.

        Parameters:
            topology_may_have_moved (bool)
                What this rebuild observed, not what it wants done: True where
                the server reported a shard mapping change, which can move
                rank addresses without moving the connection, so the
                connection re-probes before answering; False after a cluster
                change, which the switch itself already probed.
        """
        # Re-construct the existing worker queues and re-shard the currently
        # queued records
        new_worker_queues = []

        # Ask the connection for the current cluster's addresses, and adopt
        # those of whichever cluster it is on now; see the matching note in
        # GPUdbIngestor.__reconstruct_worker_queues_and_requeue_records()
        snapshot = self.gpudb._acquire_multihead_snapshot( topology_may_have_moved )

        # The caller's own list stays while the cluster answers as it did
        # when the list was supplied -- the same cluster, ranks and
        # addresses, with multi-head usable -- unless the shard mapping
        # could not be read and the head node is all there is to send to.
        # A rank added, removed or moved ends it:  the shard mapping names
        # ranks by their place in the cluster's own list.
        if self._supplied_worker_list_for is not None:
            if ( (not self._shard_map_fallback)
                 and (self._supplied_worker_list_for == _cluster_answer( self.gpudb, snapshot )) ):
                self.last_multihead_snapshot = snapshot
                return False
            # end if
            self._supplied_worker_list_for = None
        # end if

        new_worker_list = GPUdbWorkerList._from_snapshot(
                self.gpudb, snapshot,
                use_head_node_only = (self._head_node_requested or self._shard_map_fallback) )
        self.__log_debug( "Current worker list: {}".format( self.worker_list ) )
        self.__log_debug( "New worker list:     {}".format( new_worker_list ) )
        if (new_worker_list == self.worker_list):
            self.__log_debug( "Worker list remained the same; returning false" );
            return False # the worker list did not change

        # Update the worker list, and remember the exact answer its addresses
        # came from -- not the cluster -- so that a re-probe of the same
        # cluster counts as a change
        self.worker_list = new_worker_list
        self.last_multihead_snapshot = snapshot
        new_workers      = self.worker_list.get_worker_urls()

        # Create worker queues per worker URL
        for worker in new_workers:
            # Handle removed ranks
            if not worker:
                new_worker_queues.append( None )
                continue

            try: # adding a queue for a currently active rank
                wq = _WorkerQueue( worker,
                                   capacity = 1 ) # using one for now..........
                new_worker_queues.append( wq )
            except Exception as ex:
                raise GPUdbException( GPUdbException.stringify_exception( ex ) )
        # end loop over workers

        # Get the number of workers
        self.num_ranks = len( new_workers )

        # Save the new queue for future use, and with it whether the head
        # node is the one to use; see the matching note in
        # GPUdbIngestor.__reconstruct_worker_queues_and_requeue_records()
        self.is_multihead_enabled = self.worker_list.is_multihead_enabled()
        self.use_head_node = ( self._head_node_requested
                               or self._shard_map_fallback
                               or (not self.is_multihead_enabled) )
        self.worker_queues = new_worker_queues

        self.__log_debug( "Worker list was updated, returning true" )
        return True # we did change the URLs!
    # end __reconstruct_worker_queues


    def set_logger_level( self, log_level ):
        """Set the log level for the GPUdb multi-head I/O module.

        Parameters:
            log_level (int, long, or str)
                A valid log level for the logging module
        """
        try:
            self.log.setLevel( log_level )
        except (ValueError, TypeError, Exception) as ex:
            ex_str = GPUdbException.stringify_exception( ex )
            raise GPUdbException("Invalid log level: '{}'".format( ex_str ))
    # end set_client_logger_level



    @_one_ring_trip
    def get_records_by_key( self, key_values = None, expression = "", options = None, offset = 0 ):
        """Fetches records by shard key, and/or by filter expression.
        Depending on what is given, it:

        * with key values (and maybe an expression): fetches the matching
          records from the worker rank that holds them -- for a replicated
          table, from any worker rank, each holding the whole table -- with a
          fast index lookup;
        * with an expression alone: fetches the records it matches, from a
          worker rank for a replicated table and from the head node otherwise;
        * with neither: fetches the whole table, from the head node.

        Where multi-head I/O is off, everything goes to the head node.

        Parameters:
            key_values (list or dict or None)
                Values for the sharding columns of the record to fetch either in
                a list (then it is assumed to be in the order of the sharding
                keys in the record type) or a dict.  Must not have any missing
                sharding/primary column value or any extra column values.
                None or empty for none.  A table with neither a shard key nor
                a primary key takes no key values; it is
                looked up by ``expression`` alone.

            expression (str)
                Optional parameter.  If given, it is passed to ``/get/records``
                as a filter expression.

            options (dict of str to str or None)
                Any ``/get/records`` options to be passed onto the GPUdb server,
                layered over the retriever's :attr:`options`.
                Optional parameter.

            offset (int)
                Optional parameter.  The first record of the result to return,
                for paging through a large one; default 0.  A replicated table's
                pages of one lookup come from the same worker rank, as the rows
                may be in another order on another.

        Returns:
            The decoded records.
        """
        return self.__lookup( "/get/records", key_values, expression, options, offset )
    # end get_records_by_key


    @_one_ring_trip
    def get_columns_by_key( self, columns, key_values = None, expression = "", options = None, offset = 0 ):
        """Fetches the given columns of records by shard key, and/or by filter
        expression, from ``/get/records/bycolumn``; routed as
        :meth:`get_records_by_key` is.

        Parameters:
            columns (list of str)
                The columns, or column expressions, to fetch; "*" for all.

            key_values, expression, options, offset
                As :meth:`get_records_by_key` takes them.

        Returns:
            The response, with the records -- of the columns asked for, read
            by column name, as dicts are -- in "data" and "records".
        """
        if ( (not isinstance( columns, (list, tuple) )) or (not columns)
             or (not all( isinstance( column, basestring ) for column in columns )) ):
            raise GPUdbException( "Parameter 'columns' must be a non-empty list "
                                  "of column names; given %s" % str( columns ) )
        return self.__lookup( "/get/records/bycolumn", key_values, expression, options, offset,
                              columns = list( columns ) )
    # end get_columns_by_key


    def lookup( self, key_values = None, expression = "", page_size = 0, options = None ):
        """Makes a lookup whose records are read a page at a time; see
        :class:`RecordRetriever.Lookup`.  The lookup is made here and sent
        when it is read.

        Parameters:
            key_values (list or dict or None)
                The key values to look up, as :meth:`get_records_by_key`
                takes them; None or empty for none.
            expression (str)
                A filter expression applied to the records the key values
                select, or to the whole table; empty for none.
            page_size (int)
                How many records to read from the server at a time; 0, the
                default, for the server's own page size.
            options (dict of str to str or None)
                Any ``/get/records`` options for this lookup, layered over the
                retriever's :attr:`options`.

        Returns:
            The :class:`RecordRetriever.Lookup`, to iterate over once.
        """
        return RecordRetriever.Lookup( self, key_values, expression, page_size, options )
    # end lookup


    class Lookup:
        """The records one lookup returns, read a page at a time in a single
        pass: iterate over it once, and it fetches each page from the server
        as the one before it is used up.

        On a replicated table every page is taken from one worker rank, drawn
        at random when the first page is read: each rank holds the whole
        table in an order of its own, so a page from another rank could
        repeat or skip records.  A lookup made with
        :meth:`RecordRetriever.get_records_by_key` and an offset has no such
        identity -- one call cannot know whether the next is its next page --
        so those send every call with one expression to one rank per
        retriever; a lookup made here is spread over the ranks lookup by
        lookup.  A sorted lookup, and one with neither key values nor an
        expression, come from the head node.  Should the routing be rebuilt
        during the pass -- the rank leaving the cluster, a fail-over, a change
        of shard mapping -- the pass fails rather than go on from another
        rank.

        :meth:`size` is the number of records the lookup matches, known once
        its first page has been read; asking for it reads that page.

        A lookup whose first page could not be read has given no record, and
        can be iterated again; one that failed on a later page cannot.
        """

        def __init__( self, retriever, key_values, expression, page_size, options ):
            if isinstance( page_size, bool ) or (not isinstance( page_size, int )) or (page_size < 0):
                raise GPUdbException( "Parameter 'page_size' must be a non-negative "
                                      "integer; given %s" % str( page_size ) )
            if not isinstance( options, (dict, type(None)) ):
                raise GPUdbException( "Parameter 'options' must be a dict, or None; "
                                      "given %s" % str( type( options ) ) )
            self.__retriever  = retriever
            self.__key_values = key_values
            self.__expression = expression
            self.__page_size  = page_size if (page_size > 0) else retriever.gpudb.END_OF_SET
            self.__options    = options

            # Drawn with the first page, not here: a routing refresh between
            # making the lookup and reading it -- another lookup of this
            # retriever noticing a change -- must not fail a lookup that has
            # read nothing yet
            self.__worker   = None
            self.__routing  = None

            self.__page     = []
            self.__position = 0
            self.__offset   = 0
            self.__started  = False
            self.__more     = True
            self.__total    = -1
            self.__iterated = False
        # end __init__


        @property
        def worker_url( self ):
            """The worker rank every page of this lookup comes from, as a
            :class:`gpudb.GPUdb.URL`; None before the first page is read, and
            where the pages are routed by the key or come from the head node.
            """
            return self.__worker
        # end worker_url


        def size( self ):
            """How many records the lookup matches in all; reads the first
            page if none has been read.  A method rather than ``len()``, so
            that testing the lookup's truth does not send a request.

            Raises:
                GPUdbException: if the page cannot be read.
            """
            if not self.__started:
                self.__read_page()
            return self.__total
        # end size


        def __draw_worker( self ):
            """Draws the rank the pages come from, once, where a replicated
            table is looked up through the workers; a sharded table's rank is
            the key's, and a sorted lookup's, or one with neither keys nor
            expression, is the head node's.
            """
            retriever = self.__retriever
            self.__routing = retriever._routing_identity()
            sorted_lookup = RecordRetriever._asks_for_a_sort(
                    dict( retriever.options, **(self.__options or {}) ) )
            replicated_worker_lookup = ( (not retriever.use_head_node)
                                         and retriever.is_table_replicated
                                         and (bool( self.__key_values ) or bool( self.__expression ))
                                         and (not sorted_lookup) )
            if replicated_worker_lookup:
                self.__worker = retriever._random_live_worker_url()
        # end __draw_worker


        def __read_page( self ):
            retriever = self.__retriever
            if not self.__started:
                self.__draw_worker()
            # A rank drawn for this lookup is only right against the routing
            # state it was drawn from
            elif (self.__worker is not None) and (not retriever._routing_is( self.__routing )):
                raise GPUdbException( "The lookup cannot go on from rank {}: the cluster "
                                      "or shard mapping changed during it"
                                      "".format( self.__worker ) )
            response = retriever._lookup_page( self.__key_values, self.__expression, self.__options,
                                               self.__offset, self.__page_size, self.__worker )
            self.__started  = True
            self.__page     = response[ "data" ]
            self.__position = 0
            self.__offset  += len( self.__page )
            self.__total    = response[ "total_number_of_records" ]
            has_more        = bool( response[ "has_more_records" ] )
            # Read on while the count says records remain, whatever the
            # reply's own flag says: a worker rank's reply can report no more
            # records while its count says otherwise
            self.__more = bool( self.__page ) and (has_more or (self.__offset < self.__total))
            retriever._log_lookup_page( len( self.__page ), self.__offset - len( self.__page ),
                                        has_more, self.__total, self.__worker )
        # end __read_page


        def __iter__( self ):
            if self.__iterated:
                raise GPUdbException( "A lookup is read once; make another for a second pass" )
            # The pass begins with its first page in hand:  a lookup whose
            # first page could not be read has given no record, and can be
            # iterated again
            if not self.__started:
                self.__read_page()
            self.__iterated = True
            while True:
                if self.__position < len( self.__page ):
                    record = self.__page[ self.__position ]
                    self.__position += 1
                    yield record
                    continue
                if self.__started and (not self.__more):
                    return
                self.__read_page()
                if not self.__page:
                    return
        # end __iter__
    # end class Lookup


    @_one_ring_trip
    def _lookup_page( self, key_values, expression, options, offset, limit, pinned_url ):
        """One page of a :class:`Lookup`: what :meth:`get_records_by_key`
        does, with the page's size and, for a lookup read page by page from a
        replicated table, the worker rank its pages come from.
        """
        return self.__lookup( "/get/records", key_values, expression, options, offset,
                              limit = limit, pinned_url = pinned_url )
    # end _lookup_page


    def _routing_identity( self ):
        """What a :class:`Lookup` is routed against: the worker queues as
        built, and the shard version.  A rebuild of either replaces the
        identity, which is how a lookup drawn for one rank notices that the
        routing moved under it.
        """
        return ( self.worker_queues, self._shard_version )
    # end _routing_identity


    def _routing_is( self, identity ):
        """Whether the routing is still the one :meth:`_routing_identity`
        described."""
        return ( (self.worker_queues is identity[0])
                 and (self._shard_version == identity[1]) )
    # end _routing_is


    def _random_live_worker_url( self ):
        """A live worker rank drawn at random from the routing state, as a
        :class:`gpudb.GPUdb.URL`.
        """
        live = [ queue for queue in self.worker_queues if queue is not None ]
        if not live:
            raise GPUdbException( "No live worker rank is available for "
                                  "record retrieval; all {} worker rank "
                                  "slot(s) are empty (removed ranks)"
                                  "".format( len( self.worker_queues ) ) )
        return GPUdb.URL( random.choice( live ).get_url() )
    # end _random_live_worker_url


    def _log_lookup_page( self, count, offset, has_more, total, worker ):
        self.__log_debug( "Lookup page of {} record(s) at offset {}; has_more_records={}, "
                          "total={}, from {}".format( count, offset, has_more, total,
                                                       "the head node" if worker is None else worker ) )
    # end _log_lookup_page


    def __lookup( self, endpoint, key_values, expression, options, offset, columns = None,
                  limit = None, pinned_url = None ):
        """A lookup of either kind; see :meth:`get_records_by_key`.  ``limit``
        is the page's size, None for the server's own; ``pinned_url`` is the
        worker rank a :class:`Lookup` drew for its pages, None to choose by
        the key or the expression.
        """
        # Validate input parameter 'options'
        if not isinstance( options, (dict, type(None)) ):
            raise GPUdbException( "Parameter 'options' must be a"
                                  "dictionary, if given; given %s"
                                  % str( type( options ) ) )
        if isinstance( offset, bool ) or (not isinstance( offset, int )) or (offset < 0):
            raise GPUdbException( "Parameter 'offset' must be a non-negative "
                                  "integer; given %s" % str( offset ) )

        keys_given = bool( key_values )

        # Key values go with the table's key columns, whether listed in the
        # key's order or named in a dict.  A table with neither a shard key nor
        # a primary key has no columns to associate them with, let alone route
        # by, so they are refused; such a table
        # is looked up by expression alone.
        if keys_given and (not self.shard_key_builder):
            raise GPUdbException( "Cannot get key values from unsharded table "
                                  "'%s', which has no primary or shard key to "
                                  "associate them with; look it up by expression "
                                  "alone" % self.table_name )

        # Create the expression based on the record's sharded columns' values
        # and any enveloping expression given by the user
        if not keys_given:
            composite = expression or ""
        elif isinstance( key_values, dict ):
            # The dict names its columns, so the expression is built from them
            composite = self.shard_key_builder.build_expression_with_dict( key_values,
                                                                           expression )
        elif not expression:
            composite = self.shard_key_builder.build_expression_with_key_values_only( key_values )
        else:
            composite = ( "("
                          + self.shard_key_builder.build_expression_with_key_values_only( key_values )
                          + ") and (" + expression + ")" )
        # end if

        # The retriever's options, those given over them, and the lookup's
        # own expression over both; copies, so that neither is changed
        request_options = dict( self.__options )
        request_options.update( options or {} )
        if composite:
            request_options[ "expression" ] = composite
            # A fast index lookup for key values; /get/records/bycolumn takes
            # no such option
            if keys_given and (columns is None):
                request_options[ "fast_index_lookup" ] = "true"

        # The db client may have moved to another cluster since the worker
        # list was built -- failed back to its primary, which does not count
        # as a cluster switch -- so look the records up on that cluster's
        # workers rather than the old one's
        if self.__is_on_another_cluster():
            self.__update_worker_queues( self.num_cluster_switches )

        # An object on the head node for want of usable worker ranks follows
        # the cluster's later verdict:  a probe since the worker list was
        # built may have found the ranks answering, so the list is rebuilt
        # before the lookup goes
        if self.__worker_ranks_may_be_usable_again():
            self.__update_worker_queues( self.num_cluster_switches )

        # We may need the timestamp later
        retrieval_attempt_timestamp = time.time()
        curr_url = self.__curr_head_node_url
        curr_count_cluster_switches = self.num_cluster_switches

        try:
            if pinned_url is not None:
                url = pinned_url
            else:
                url = self.__lookup_url( key_values, keys_given, composite,
                                         sorted_lookup = self._asks_for_a_sort( request_options ) )

            if self.__is_log_level_trace_enabled():
                self.__log_trace( "Retrieving key values {} with expression <{}> from {}"
                                  "".format( key_values, composite, url ) )

            response, raw_response = self.__request( endpoint, url, request_options, offset, columns,
                                                     limit )
            if not response.is_ok():
                raise GPUdbException( response.get_error_msg() )

            # Check if shard re-balancing is under way at the server; if so,
            # the shard mapping needs to be updated
            if ( response.get( C._info )
                 and (response[ C._info ].get( C._data_rerouted ) == C._true) ):
                self.__update_worker_queues( curr_count_cluster_switches )

            return self.__decoded( response, raw_response, columns )
        except GPUdbUnauthorizedAccessException as ex:
            # Any permission related problem should get propagated
            self.__log_debug( "Caught GPUdb UNAUTHORIZED exception: "
                              "{}".format( str(ex) ) )
            raise
        except GPUdbException as ex:
            self.__log_debug( "Caught GPUdb exception: {}"
                              "".format( str(ex) ) )

            did_failover_succeed = False
            # If some connection issue occurred, we want to force an HA failover
            if ( isinstance(ex, (GPUdbConnectionException, GPUdbExitException))
                 or ex.had_connection_failure() ):
                self.__log_debug( "Caught EXIT exception or had other "
                                  "connection failure: {}"
                                  "".format( str(ex) ) )

                # We did encounter an HA failover trigger.  The fail-over
                # belongs to the caller's lookup, or page of one, and is
                # counted against its ring trip:  the lookup is made again
                # from inside this call, and were its fail-overs counted from
                # there, a lookup facing a ring where every cluster fails it
                # while reporting itself running would go round it without end
                trip = _ring_trip_of( self )
                trip.met( "{}: {}".format( str( curr_url ), str( ex ) ) )
                try:
                    # Switch to a different cluster in the HA ring, if any
                    self.__force_failover( curr_url, trip )
                    did_failover_succeed = True
                except GPUdbException as ex2:
                    # The lookup has tried every cluster; let the user know,
                    # with the causes met on each in the order met
                    raise GPUdbException( "{second}.  Causes met on the clusters tried, the "
                                          "first first: {causes}"
                                          "".format( second = str(ex2),
                                                     causes = trip.causes_met() ),
                                          had_connection_failure = True )
                # end try
            else:
                # For debugging purposes only (can be very useful!)
                self.__log_debug( "Caught GPUdbException: {}"
                                  "".format( str(ex) ) )
            # end if

            self.__log_debug( "Did failover succeed? {}"
                              "".format( did_failover_succeed ) )

            # Update the worker queues since we've failed over to a
            # different cluster
            self.__log_debug( "Updating worker queues" )
            try:
                updated_worker_queues = self.__update_worker_queues( curr_count_cluster_switches )
                routing_failure = _operation_of( self ).routing_failure
            except GPUdbException as ex3:
                if not ( did_failover_succeed and _is_connection_failure( ex3 ) ):
                    raise
                updated_worker_queues = False
                routing_failure = str( ex3 )
            # end try
            self.__log_debug( "Did we update the worker queue? {}"
                              "".format( updated_worker_queues ) )

            # Without the shard mapping of the cluster failed over to there is
            # no worker list of its own to look the records up on, and the one
            # held is the failed cluster's.  The read of the mapping went round
            # what was left of the ring, as a request through the connection
            # does, so every cluster has been tried:  report, rather than send
            # the lookup back to the cluster that failed it.
            if did_failover_succeed and (routing_failure is not None):
                trip.met( "reading the shard mapping after failing over: {}"
                          "".format( routing_failure ) )
                raise GPUdbException( "The lookup could not be routed on a cluster failed over "
                                      "to.  Causes met on the clusters tried, the first first: {}"
                                      "".format( trip.causes_met() ),
                                      had_connection_failure = True )

            retry = ( did_failover_succeed
                      or updated_worker_queues
                      or (retrieval_attempt_timestamp < self._shard_update_time) )
            if retry:
                self.__refuse_to_go_on_from( pinned_url, ex )
                # Fetch the records again, from wherever they now are -- the
                # same page of them
                try:
                    self.__log_debug( "Retrying fetching the records" )
                    return self.__lookup( endpoint, key_values, expression, options, offset, columns,
                                          limit, pinned_url )
                except Exception as ex2:
                    # Re-setting the exception since we may re-try again
                    raise GPUdbException( GPUdbException.stringify_exception( ex2 ) )
                # end try
            # end if

            raise GPUdbException( str(ex) )
        except Exception as ex:
            ex_str = GPUdbException.stringify_exception( ex )
            self.__log_debug( "Caught regular exception: {}"
                              "".format( ex_str ) )

            # Retrieval failed, but maybe due to shard mapping changes (due to
            # cluster reconfiguration)? Check if the mapping needs to be updated
            # or has been updated by another thread already after the
            # insertion was attempted
            updated_worker_queues = self.__update_worker_queues( curr_count_cluster_switches )

            retry = ( updated_worker_queues
                      or (retrieval_attempt_timestamp < self._shard_update_time) )

            if retry:
                self.__refuse_to_go_on_from( pinned_url, ex )
                # We need to fetch the records again: the same page of them
                try:
                    self.__log_debug( "Retrying fetching the records" )
                    return self.__lookup( endpoint, key_values, expression, options, offset, columns,
                                          limit, pinned_url )
                except Exception as ex2:
                    # Re-setting the exception since we may re-try again
                    raise GPUdbException( GPUdbException.stringify_exception( ex2 ) )
                # end try
            # end if

            raise GPUdbException( ex_str )
        # end try
    # end __lookup


    @staticmethod
    def __refuse_to_go_on_from( pinned_url, failure ):
        """A page pinned to one rank is not tried again: the routing was
        rebuilt, so the rank may be gone, and a page from another rank could
        repeat or skip records.
        """
        if pinned_url is not None:
            raise GPUdbException( "The lookup cannot go on from rank {} after a change "
                                  "of cluster or shard mapping: {}"
                                  "".format( pinned_url, str( failure ) ) )
    # end __refuse_to_go_on_from


    @staticmethod
    def _asks_for_a_sort( options ):
        """Whether a lookup's options ask the server to sort its records:
        a ``sort_by`` or an ``order_by`` that is not empty.  /get/records takes
        the first and /get/records/bycolumn the second.
        """
        return bool( options.get( "sort_by" ) ) or bool( options.get( "order_by" ) )
    # end _asks_for_a_sort


    def __lookup_url( self, key_values, keys_given, composite, sorted_lookup = False ):
        """The URL a lookup goes to: the head node, where multi-head I/O is off,
        or the lookup asks the server to sort its records (a worker rank does
        not sort, and refuses the request, whatever the table), or no key
        values are given for a sharded table, or neither key values nor an
        expression for a replicated one; otherwise a worker rank -- the one holding the key's shard, or, for a
        replicated table, a live one picked by the lookup's expression mixed
        with a value drawn once per retriever, so that this retriever's pages
        of one lookup come from one worker while other retrievers spread the
        same expression over the ranks.
        """
        if self.use_head_node:
            # The worker list is the head node's own single-entry list in
            # this case; see the note where use_head_node is set
            return GPUdb.URL( self.worker_queues[0].get_url() )

        if sorted_lookup:
            return self.gpudb.get_url( stringified = False )

        if self.is_table_replicated:
            if not composite:
                return self.gpudb.get_url( stringified = False )
            live = [ index for index, queue in enumerate( self.worker_queues ) if queue is not None ]
            if not live:
                raise GPUdbException( "No live worker rank is available for "
                                      "record retrieval; all {} worker rank "
                                      "slot(s) are empty (removed ranks)"
                                      "".format( len( self.worker_queues ) ) )
            index = live[ (zlib.crc32( composite.encode( "utf-8" ) ) ^ self.__rank_salt) % len( live ) ]
            return GPUdb.URL( self.worker_queues[ index ].get_url() )

        if not keys_given:
            return self.gpudb.get_url( stringified = False )

        if (self.routing_table is None):
            # No shard mapping was ever obtained; try once more, then fall
            # back to the head node rather than failing the lookup or
            # sending every one to worker index 0 (the first worker rank,
            # not the head node).  See the matching note in
            # GPUdbIngestor.insert_record().
            self.__update_worker_queues( self.num_cluster_switches )
            if not self.routing_table:
                self.__log_warn( "No shard mapping is available for table "
                                 "'{}'; falling back to the head node for "
                                 "this retriever".format( self.table_name ) )
                # ORDER IS LOAD-BEARING: the rebuild reads use_head_node
                # to decide which worker list to construct, so the flag must
                # be set first.
                self._shard_map_fallback = True
                self.use_head_node = True
                self.__reconstruct_worker_queues()
                # Post-condition, asserted rather than assumed: with the
                # multi-head list still in place, worker index 0 would be the
                # first worker rank, silently
                if ( (len( self.worker_queues ) != 1)
                     or (self.worker_queues[0] is None) ):
                    raise GPUdbException( "Could not fall back to the head "
                                          "node for table '{}': the worker "
                                          "queues are still the multi-head "
                                          "list ({} slots)"
                                          "".format( self.table_name,
                                                     len( self.worker_queues ) ) )
                return GPUdb.URL( self.worker_queues[0].get_url() )
        elif (not self.routing_table):
            # The database ANSWERED and supplied an empty shard map.
            # Falling back would hide a server failure behind lookups that
            # appear to work, so report it.
            raise GPUdbException( "The database supplied an empty shard "
                                  "mapping for table '{}'; cannot route "
                                  "by shard key"
                                  "".format( self.table_name ) )

        # Use sharding to find the appropriate worker
        shard_key = self.shard_key_builder.build_key_with_shard_values_only( key_values )
        worker_index = shard_key.route( self.routing_table )

        # Check that the index is within bounds
        if (worker_index >= len(self.worker_queues)):
            raise GPUdbException( "Sharded worker index is out of bound: {} "
                                  "(# worker ranks {})"
                                  "".format( worker_index, len(self.worker_queues) ) )

        # Guard against a removed rank; its slot is kept as None so that
        # the routing table's indices stay aligned with the rank numbering
        worker_queue = self.worker_queues[ worker_index ]
        if worker_queue is None:
            raise GPUdbException( "Worker rank with index {} has been "
                                  "removed from the cluster; it cannot "
                                  "serve records (# worker ranks {})"
                                  "".format( worker_index,
                                             len(self.worker_queues) ) )
        return GPUdb.URL( worker_queue.get_url() )
    # end __lookup_url


    def __request( self, endpoint, url, options, offset, columns, limit = None ):
        """Sends a lookup to the given URL, and returns the response, and,
        for one by column, the raw response its records are decoded from.
        """
        obj = {}
        obj[ 'table_name' ] = self.table_name
        if columns is not None:
            obj[ 'column_names' ] = columns
        obj[ 'offset'     ] = offset
        obj[ 'limit'      ] = self.gpudb.END_OF_SET if limit is None else limit
        obj[ 'encoding'   ] = "binary"
        obj[ 'options'    ] = self.gpudb._GPUdb__sanitize_dicts( options )

        if columns is None:
            return self.gpudb._GPUdb__submit_request( endpoint, obj, url = url,
                                                      convert_to_attr_dict = True ), None
        return self.gpudb._GPUdb__submit_request( endpoint, obj, url = url, get_rsp_cext = True,
                                                  convert_to_attr_dict = True,
                                                  return_raw_response_too = True )
    # end __request


    def __decoded( self, response, raw_response, columns ):
        """The response with its records decoded, in "data" and "records"."""
        if columns is None:
            # Decode the records (using the C-extension RecordType object)
            records = GPUdbRecord.decode_binary_data( self.record_type.record_type,
                                                      response["records_binary"] )
        else:
            # A response by column is of the columns asked for, with a type of
            # its own
            record_type = RecordType.from_dynamic_schema( response.response_schema_str, raw_response,
                                                          response.binary_encoded_response )
            records = _Util.convert_cext_records_to_ordered_dicts(
                    record_type.decode_dynamic_records( raw_response, response.binary_encoded_response ) )
            del response[ "binary_encoded_response" ]
            del response[ "json_encoded_response" ]

        # Replace the encoded records in the response with the decoded records
        response["data"]    = records
        response["records"] = records
        return response
    # end __decoded

# end class RecordRetriever
