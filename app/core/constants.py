# =============================================================================
# COMMS Service -- Shared Schema Constants (Phase 3a, item 6)
# =============================================================================
#
# Single source of truth for cross-package constants. Two families
# live here (Release-Hardening added the second):
#
#   - string-column widths consumed by more than one package, and the
#     bounds of the events' fields;
#   - the comms-native chat type keys (MSG_TYPE_*) and the external-
#     domain patterns (DOMAIN_LITERAL_PATTERNS), each consumed by two
#     parties that must never import one another (see their blocks).
#
# Column widths:
#
#   MAX_TYPE_KEY_LEN  -- notifications.type        (app/engine/models.py)
#                        + the profile loader's key check
#                        (app/profile/loader.py) + ingest validation of
#                        the notification_request event
#                        (app/transport/events.py)
#   MAX_CATEGORY_LEN  -- category_mutes.category   (app/audience/models.py)
#                        + profile category check  (app/profile/loader.py)
#   MAX_TITLE_LEN / MAX_BODY_LEN -- notifications.title / .body
#                        (app/engine/models.py) + ingest validation
#                        (app/transport/events.py)
#   MAX_IDEMPOTENCY_KEY_LEN / MAX_CORRELATION_LEN / FINGERPRINT_LEN --
#                        notifications.idempotency_key / .correlation /
#                        .fingerprint (app/engine/models.py) + the
#                        intake_outcomes table + ingest validation of
#                        the notification_request event
#                        (app/transport/events.py)
#   MAX_EMAIL_LEN / MAX_TIMEZONE_LEN /
#   MIN_TELEGRAM_ID / MAX_TELEGRAM_ID -- the recipient snapshot
#                        (app/audience/models.py) + the synchronous
#                        upsert (app/api/recipients.py) + the
#                        user_upserted envelope (app/transport/events.py)
#   MAX_LOCALE_LEN    -- recipients.locale and the messaging columns of a
#                        language (app/messaging/models.py) + the
#                        `language` of a notification_request
#   MAX_GROUP_KEY_LEN -- group_memberships.group_key
#                        (app/audience/models.py) + the group_changed
#                        envelope (app/transport/events.py)
#   MAX_TARGET_VALUE_LEN -- notifications.target_value
#                        (app/engine/models.py) + the target of a
#                        notification_request and of a reminder_cancel
#                        (app/transport/events.py)
#
# THE BOUNDS OF AN EVENT'S FIELDS ARE THE CONTRACT'S (CT-1): every
# constant below that bounds a field of an event or of the PUT body --
# and with it the column the field is stored in -- is READ from
# deploy/contract/events.schema.json (app/core/contract.py), never
# written here. The file is the one place the number is: the parse, the
# PUT body, the column and the product all read it.
#
# WHY HERE (and not introspected from the models, as in Phase 2):
#   The profile validator used to read these widths off the mapped
#   columns at import time. That was honest, but it made profile/loader
#   import audience/models while audience/prefs already imports
#   profile/registry -- the two packages became MUTUALLY dependent.
#   Constants in core (the shared bottom layer: core imports neither
#   engine nor audience) break the cycle; the "constant matches the
#   actual column width" honesty moves to a unit test, where
#   cross-package imports are free (tests/test_profile_loader.py).
#
# CHANGING A WIDTH:
#   Widen the bound in the contract file (or the constant, for a column
#   no event names) AND ship the alembic migration that alters the column
#   in the same change; the consistency test fails otherwise.
# =============================================================================

import re

from app.core.contract import SCHEMA, number, prop, the
from app.core.profile_contract import record_field

# Width of notifications.type: the `type` of a notification_request.
MAX_TYPE_KEY_LEN = number(prop("notification_request", "type"), "maxLength")

# Width of category_mutes.category (preference category keys,
# family-granular: e.g. "reminder" covers reminder_24h/1h/10min): the
# bound of the type record's `category` in the profile contract
# (deploy/contract/profile.schema.json, CT-3).
MAX_CATEGORY_LEN: int = record_field("category")["maxLength"]

# Widths of notifications.title / notifications.body: the `title` and
# `body` of a notification_request -- an over-long title is rejected at
# the stream boundary with a clear error, not a DB DataError.
MAX_TITLE_LEN = number(prop("notification_request", "title"), "maxLength")
MAX_BODY_LEN = number(prop("notification_request", "body"), "maxLength")

# The largest letter of an llm job (P5-1): characters of its canonical
# JSON (app/engine/service.py canonical_fingerprint encoding) -- the
# chat messages, the response schema and the model parameters together.
# A conversation with its instruction does not fit MAX_BODY_LEN; the
# ceiling is ours, the product's own limit is the model's context.
MAX_LLM_LETTER_CHARS = number(
    prop("notification_request", "llm"), "x-maxCanonicalJsonChars",
)

# How deep the `data` of an event may nest (EM-1 FIX-2); the data object
# itself is the first level. The deepest data a product sends is an llm
# letter's response_format: data -> llm -> response_format -> json_schema
# -> schema, then two levels for every object nested in the schema
# (properties -> the field's schema). The contract's 64 holds a schema
# nested some 29 objects deep -- far past any real one -- and stays far
# under Python's recursion limit (1000) less the frames the consumer
# already stands on.
# Deeper is refused at the parse, before any code walks it.
MAX_JSON_DEPTH = number(SCHEMA, "x-maxDepth")

# The product's own email (EM-1): the `email` block of a
# notification_request -- subject, text and html, each in characters,
# sent to the provider as they came. The subject is as long as a title;
# the text and the HTML sit far under the provider's message size and
# keep a stream entry and a job's row within the llm letter's order of
# size (MAX_LLM_LETTER_CHARS).
MAX_EMAIL_SUBJECT_LEN = number(
    prop("notification_request", "email", "subject"), "maxLength",
)
MAX_EMAIL_TEXT_LEN = number(
    prop("notification_request", "email", "text"), "maxLength",
)
MAX_EMAIL_HTML_LEN = number(
    prop("notification_request", "email", "html"), "maxLength",
)

# THE SIZE OF WHAT COMES IN (PERF-3). Each is checked BEFORE the bytes are
# decoded or parsed, and a refusal names the field and the number, never
# the value. Each sits above the largest input comms accepts by its own
# field limits, so no input accepted before PERF-3 is refused by it.
#
# A stream entry's `data`, in bytes (app/transport/events.py
# parse_event): the largest entry the field limits allow is an email job
# -- title, body, subject, text and html at their limits, 4 bytes a
# character in UTF-8, about 1.28 MB -- an llm job about 0.8 MB.
MAX_EVENT_DATA_BYTES = number(SCHEMA, "x-maxDataBytes")
# A job's action_data, in bytes of its compact UTF-8 JSON (the deep-link
# intent and the template's scalars, hundreds of bytes at the products).
MAX_ACTION_DATA_BYTES = number(
    prop("notification_request", "action_data"), "x-maxJsonBytes",
)
# A REST request's body, in bytes (app/api/body_limit.py): the largest
# body the field limits allow is a message or a variant -- 5000
# characters, up to 6 bytes each as JSON escapes -- about 30 KB.
MAX_REQUEST_BODY_BYTES = 1024 * 1024

# The ceiling of a type's max_audio_bytes (P5-2): an audio body is held
# in the attempt's memory whole, and once more as base64 in the request
# -- 20 MiB is about 50 MiB of one attempt's memory. The profile
# contract's ceiling of `max_audio_bytes` (CT-3).
MAX_LLM_AUDIO_BYTES: int = record_field("max_audio_bytes")["maximum"]

# The largest answer of an llm provider comms reads (CH-2): the response
# body, as decoded, counted while it is read -- a guard of the worker's
# memory, never a judgement of the answer. The largest letter comms takes
# (MAX_LLM_LETTER_CHARS) answered at its length, every character escaped
# as \uXXXX (6 bytes), is about 1.2 MB; the answers products ask for
# today -- a support message translated, at most MAX_MESSAGE_BODY_LEN
# characters -- are tens of kilobytes. Above it the answer is not a
# model's: a broken gateway, another server at the set's address.
MAX_LLM_ANSWER_BYTES = 4 * 1024 * 1024

# The longest signed link to a body (P5-2, `llm_audio.url`): a presigned
# object URL of an S3-compatible store is a few hundred characters.
MAX_LLM_AUDIO_URL_LEN = number(
    prop("notification_request", "llm_audio", "url"), "maxLength",
)

# The longest name of an llm key set (LLM_KEY_SETS, app/core/channels.py)
# -- the width of llm_calls / llm_answers columns that hold it: the
# bound of a name of the type record's `llm_sets` in the profile
# contract (CT-3).
MAX_LLM_SET_NAME_LEN: int = record_field("llm_sets")["items"]["maxLength"]

# Width of notifications.target_value -- the address of a job as the
# product wrote it: a recipient uuid, a group key or "*" (R-2). A uuid
# is read by UUID(), which takes any number of '-', 'urn:' and 'uuid:'
# around its 32 digits, and the value is kept as sent (it is compared by
# equality, never put into one form) -- so the form check alone bounds
# nothing, and a longer value reached the INSERT: the request was held,
# and the person it named with it. Refused at the parse instead, past
# this width, for every target type (the contract states it on the uuid
# form, the one it bounds: a group key and "*" are narrower).
MAX_TARGET_VALUE_LEN = number(the("recipientTarget"), "maxLength")

# A reminder_cancel (R-2): how many type keys its `types` may name, and
# how long each may be. A cancel's list is bounded only by the types a
# profile declares, and the contract's 1000 stands far above any profile
# and far below the driver's ceiling of parameters in one statement
# (32767, asyncpg): past that ceiling the cancel's statement failed as a
# transient error, and the cancel was held for good, with every later request under its
# correlation. A key is compared with notifications.type by equality,
# never stored.
MAX_CANCEL_TYPES = number(prop("reminder_cancel", "types"), "maxItems")
MAX_CANCEL_TYPE_KEY_LEN = number(
    prop("reminder_cancel", "types", "[]"), "maxLength",
)

# Width of notifications.idempotency_key -- the producer-supplied
# dedup key of a stream-ingested notification request (Phase 3c), and of
# every column that keeps a key of the REST API's Idempotency-Key.
MAX_IDEMPOTENCY_KEY_LEN = number(
    prop("notification_request", "idempotency_key"), "maxLength",
)

# ONE page-size bound for every listing route (F1.4, app/api/paging.py):
# out of 1..PAGE_LIMIT_MAX is refused, never clamped.
PAGE_LIMIT_MAX = 100
PAGE_LIMIT_DEFAULT = 20

# The window of the channel health answer, in minutes (P2-4, spec §6.7,
# app/engine/health.py): out of 1..HEALTH_WINDOW_MAX_MINUTES is refused,
# never clamped. The ceiling is one day -- the shortest retention a
# deploy can have (NOTIFICATION_RETENTION_DAYS >= 1, or 0 = off), so the
# window is never longer than the retention period. What retention can
# still take out of a window: app/engine/health.py, KNOWN CEILING.
HEALTH_WINDOW_MAX_MINUTES = 1440
HEALTH_WINDOW_DEFAULT_MINUTES = 60

# How many journal rows one page of the changes feed may scan (P2-3,
# app/engine/changes.py). A page stops at `limit` distinct jobs or at
# this many rows, whichever comes first: a broadcast that wrote ten
# thousand rows in one transaction is walked in pages of this size, its
# key repeated once per page -- a bounded repeat, never an unbounded
# scan.
CHANGES_SCAN_ROWS = 5000

# How much longer than the consumer's blocking read (CONSUMER_BLOCK_MS) a
# redis client waits for any answer before it calls redis gone (H1,
# app/transport/connection.py). The socket timeout bounds EVERY read,
# the blocking XREADGROUP included (redis-py does not extend it for
# BLOCK), so it is derived as block + this margin: longer than the
# block by construction, and no setting can make an empty wait an
# error. Ten seconds absorbs a slow redis (an AOF fsync stall) without
# calling it dead.
REDIS_TIMEOUT_MARGIN_SECONDS = 10.0

# How long a redis connection may idle before it is PINGed ahead of its
# next command; every connection is PINGed before its first command as
# well (app/transport/connection.py, THE CONNECTION IS CHECKED).
REDIS_HEALTH_CHECK_SECONDS = 30.0

# The push relay (P3-1, app/transport/push_relay.py): how often it looks
# at the outbox, and how many outbox rows one tick reads. Constants, not
# settings: neither is a decision a deploy has to make -- a push is a
# hint that only makes the product read sooner. Since intake wakes the
# worker (P4-2, app/engine/wake.py) a job is attempted moments after it
# is accepted, so this tick is no longer small beside the worker's
# wait: up to one second of a push's delay is the relay's own.
PUSH_RELAY_INTERVAL_SECONDS = 1.0
PUSH_RELAY_BATCH = 500

# About how many entries the stream of the inbound's hints keeps (TI-2,
# app/transport/inbound_relay.py). The number the contract names
# (deploy/contract/inbound-push.schema.json).
INBOUND_STREAM_MAXLEN = 10_000

# The longest link comms fetches or puts by: the event contract's, the audio
# body's (TI-3 takes the same for a person's file).
MAX_LINK_LEN = number(
    prop("notification_request", "llm_audio", "url"), "maxLength",
)

# recipients.version is a BigInteger: the snapshot version's ceiling is
# the column's (F1.4). The floor is 1 -- 0 marks rows written before
# versions existed (migration 0014).
MAX_SNAPSHOT_VERSION = number(the("snapshotVersion"), "maximum")

# Width of notifications.correlation -- the product's own reference on
# the envelope (F1.2), stored untouched and never interpreted. Two
# consumers: the column (app/engine/models.py) and the envelope parser
# (app/transport/events.py).
MAX_CORRELATION_LEN = number(
    prop("notification_request", "correlation"), "maxLength",
)

# notifications.fingerprint -- a SHA-256 hex digest (F1.2), the
# byte-level identity of a request under its idempotency key.
FINGERPRINT_LEN = 64

# -----------------------------------------------------------------------------
# Recipient snapshot widths (R-2 item 1)
# -----------------------------------------------------------------------------
# More than one consumer each, which is why they live here and not next
# to the columns: of the column itself (app/audience/models.py), the
# synchronous HTTP surface (app/api/recipients.py) and the event
# envelope (app/transport/events.py), every width below is read by at
# least two. Before this, each place carried its own number, and two
# of them disagreed with the column --
# an over-long locale passed the envelope and died on the INSERT, which
# is the defect class this release closes. A width that only one place
# knows is a width the other places will get wrong.
#
# CHANGING ONE: widen the bound in deploy/contract/events.schema.json AND
# ship the alembic migration in the same change -- `alembic check` and
# the consistency test pin the column to the constant.

# recipients.email -- the RFC 5321 maximum for a whole address
# (64 local + @ + 255 domain): the snapshot's `email`, and every address
# comms is given (app/core/email_address.py).
MAX_EMAIL_LEN = number(prop("user_upserted", "email"), "maxLength")

# recipients.locale and the messaging columns of a language: the width of
# a language tag, the `language` of a letter to an address. The
# snapshot's `locale` is bounded by its form (two or three letters), not
# by this width.
MAX_LOCALE_LEN = number(prop("notification_request", "language"), "maxLength")

# recipients.timezone -- an IANA zone name ("Europe/Berlin").
MAX_TIMEZONE_LEN = number(prop("user_upserted", "timezone"), "maxLength")

# A name of the AI clients' door (O-2, O-3): a right or a role of the
# profile's `oauth` (app/profile/oauth.py is_name), recipient_roles.role,
# an item of `roles` of a recipient's snapshot -- one width.
MAX_OAUTH_NAME_LEN = number(the("roleName"), "maxLength")

# The roles one recipient's snapshot may carry (O-3).
MAX_RECIPIENT_ROLES = number(prop("user_upserted", "roles"), "maxItems")

# group_memberships.group_key -- opaque product-facing audience key
# ("masters", "admins"). Same width class as sections.key.
MAX_GROUP_KEY_LEN = number(the("groupKey"), "maxLength")

# recipients.telegram_id is a BigInteger, and the bound IS the column's
# range: comms does not own the id space (the platform does), so any
# narrower window would be a policy invented here. Out of range the
# value is not a large id, it is a broken one -- and without this bound
# it reaches the INSERT and comes back as a database error.
MIN_TELEGRAM_ID = number(prop("user_upserted", "telegram_id"), "minimum")
MAX_TELEGRAM_ID = number(prop("user_upserted", "telegram_id"), "maximum")


# -----------------------------------------------------------------------------
# Comms-native chat notification type keys (arch doc #15: chat is a
# BASELINE capability)
# -----------------------------------------------------------------------------
# app/notifier.py emits these three types unconditionally -- chat is a
# core comms capability, not a product feature. A type with no
# category bypasses the mute gate (§2.5), which would make chat
# notifications unmutable; therefore EVERY product profile must
# register all three with a non-empty category, enforced at startup
# by app/profile/loader.py.
#
# WHY HERE (Release-Hardening, mandatory fix 2): the loader validator
# and the notifier need the same three keys. Importing the notifier
# from profile/ would invert the layers; duplicating the tuple would
# drift when a fourth chat type appears. core is the shared bottom
# layer both already depend on (same reasoning as the column widths
# above).
MSG_TYPE_PARTICIPANT_MESSAGE = "msg.participant_message"
MSG_TYPE_SUPPORT_MESSAGE = "msg.support_message"
MSG_TYPE_THREAD_CLOSED = "msg.thread_closed"

# The full baseline set the profile loader validates against. Append
# here when comms grows a fourth chat type -- the loader and the
# notifier pick it up from this one place.
MSG_TYPE_KEYS = (
    MSG_TYPE_PARTICIPANT_MESSAGE,
    MSG_TYPE_SUPPORT_MESSAGE,
    MSG_TYPE_THREAD_CLOSED,
)


# -----------------------------------------------------------------------------
# External-domain literal patterns (arch doc §2.6 / decision 13)
# -----------------------------------------------------------------------------
# Domains live in ENV, never in data and never in code; URLs are
# assembled at the edge. Two consumers share these patterns:
#
#   - scripts/check_domain_literals.py -- the CI fence over app/ CODE;
#   - app/profile/loader.py -- the startup fence over profile DATA
#     (types.yaml / templates/*.yaml), Release-Hardening item 3b.
#
# WHY HERE (and not imported from the script): the Docker image ships
# app/ but NOT scripts/ -- the loader importing the script would break
# container startup. The patterns live in app; the script imports them
# from here (single source, packaging-safe direction).
#
# A real scheme is required on purpose (the secret sanitizer's
# "://"-only regex must not trip the code fence); the bare Telegram
# hosts cover the incident class that appears WITHOUT a scheme in
# message text. NOTE: these pattern SOURCE strings do not match
# themselves ("https?://" is not matched by the compiled https?://).
DOMAIN_LITERAL_PATTERNS = (
    re.compile(r"https?://", re.IGNORECASE),
    re.compile(r"\b(?:t\.me|telegram\.(?:org|me))\b", re.IGNORECASE),
)


# The type of the letter of a sign-in by a code (A-3, the contract's form
# 4.4, part A 1.5): its texts are the product's -- the profile declares
# it with channels [email] and lane interactive and an email subject and
# body in every language of the instance, or a start with LOGIN_EMAIL_ENABLED
# true is refused (app/profile/loader.py login_letter_problems).
LOGIN_LETTER_TYPE = "login.email_code"
