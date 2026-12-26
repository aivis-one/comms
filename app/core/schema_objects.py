# =============================================================================
# COMMS Service -- Schema objects the MIGRATIONS own (R-3)
# =============================================================================
#
# WHY THIS MODULE EXISTS. Schema invariants live in the migration, not
# in __table_args__ -- a decision with its reason written down
# (app/messaging/models.py header, migration 0006): one reviewable file
# holds every invariant. The price of that decision is that
# Base.metadata does not know about them, and `alembic revision
# --autogenerate` compares the database against the metadata: an object
# it cannot find in the metadata reads as surplus in the database, so
# it proposes a DROP. On a schema at head that was ten `remove_index`
# operations, four of them the uniqueness that keeps replayed
# notifications from duplicating and threads from splitting in two.
#
# The first thing a new team does is add a column and run autogenerate.
# Their one `add_column` would arrive with ten drops around it.
#
# TWO LISTS, BECAUSE THERE ARE TWO QUESTIONS.
#
#   MIGRATION_OWNED_INDEXES answers "do not propose dropping this".
#   It is consumed by include_object below and covers exactly the
#   objects autogenerate compares and would otherwise offer to remove.
#
#   MIGRATION_OWNED_INVARIANTS answers "this MUST be in the database".
#   It is consumed by the suite, which asks the database directly, and
#   it covers one object more -- see the CHECK note below.
#
# A NAME IS NOT AN INVARIANT -- ITS DEFINITION IS. The existence list
# pins each index's definition, not just its name, because the two come
# apart: an index recreated under the same name WITHOUT `UNIQUE` passes
# a by-name check, passes `alembic check`, and lets two live DMs
# exist for one pair. That was measured, not imagined -- the invariant
# was dead and both detectors were green. Two facts are pinned per
# index: the catalog's `indisunique` flag, which is what died in that
# experiment and which Postgres reports identically across versions,
# and the rendered definition, which is what catches a changed
# predicate or column list. A major Postgres upgrade may reformat the
# rendered text: then the definition half goes red, the uniqueness half
# stays green, and a person looks at the diff -- which is the intended
# outcome, not a malfunction.
#
# A LEGITIMATE CHANGE updates the line here in the same commit as the
# migration, exactly as a column width is updated together with its
# constant.
#
# THE LISTS ARE NAMED, NOT A BLANKET. "Skip every index the metadata
# does not reference" would also silence a genuinely stray index, and a
# stray index IS drift worth reporting. An object absent from the list
# is reported, which is the whole point: adding a migration-only object
# without listing it here turns CI red rather than quiet.
#
# WHAT THE FILTER COSTS, stated where the filter is: autogenerate now
# says nothing about these objects IN EITHER DIRECTION. If a later
# migration drops uq_threads_dedup_dm or redefines its partial WHERE,
# `alembic check` stays green. That silence is exactly why the second
# list exists and why the suite asserts existence against the live
# schema instead of trusting the comparison.
# =============================================================================

from dataclasses import dataclass
from typing import Any

from sqlalchemy.schema import SchemaItem


@dataclass(frozen=True)
class IndexShape:
    """What an index must BE, beyond being present under its name.

    unique:     pg_index.indisunique. Stable wording across Postgres
                versions, and the property that silently died when the
                index was recreated without UNIQUE.
    definition: pg_indexes.indexdef, as Postgres renders it. Catches a
                changed predicate, column list or order -- the ways an
                index stays unique and stops meaning what it meant.
    """

    unique: bool
    definition: str

# Declared in migrations, absent from Base.metadata, and compared by
# autogenerate -- which is why each one needs muting by name.
MIGRATION_OWNED_INDEXES: dict[str, IndexShape] = {
    # -- Uniqueness that is an invariant, not an optimization --
    # One key, one accepted job (F1.2: plain, the key is NOT NULL).
    # Replay of a request collapses onto it; other bytes are a conflict.
    "uq_notifications_idempotency_key": IndexShape(
        unique=True,
        definition=(
            "CREATE UNIQUE INDEX uq_notifications_idempotency_key "
            "ON public.notifications USING btree (idempotency_key)"
        ),
    ),
    # A replay of the same rejected or conflicting bytes records once.
    "uq_intake_outcomes_key_fingerprint_outcome": IndexShape(
        unique=True,
        definition=(
            "CREATE UNIQUE INDEX uq_intake_outcomes_key_fingerprint_outcome "
            "ON public.intake_outcomes USING btree "
            "(idempotency_key, fingerprint, outcome)"
        ),
    ),
    # The inbox keyset (D1 / R7, migration 0016): a page is an index
    # range scan in the keyset's own order, sent rows only; each row it
    # walks is probed for its job's expiry_at by the primary key (R-5,
    # KNOWN CEILING on app/engine/service.py _job_not_expired). The
    # badge count is ix_notification_deliveries_unread's (H15).
    "ix_deliveries_inbox_keyset": IndexShape(
        unique=False,
        definition=(
            "CREATE INDEX ix_deliveries_inbox_keyset "
            "ON public.notification_deliveries USING btree "
            "(recipient_id, channel, sent_at DESC, id DESC) "
            "WHERE ((status)::text = 'sent'::text)"
        ),
    ),
    # "One DM per pair" (while it lives) -- partial unique index.
    "uq_threads_dedup_dm": IndexShape(
        unique=True,
        definition=(
            "CREATE UNIQUE INDEX uq_threads_dedup_dm ON public.threads "
            "USING btree (client, operator_kind, operator_value) "
            "WHERE (((kind)::text = 'dm'::text) "
            "AND (subject_type IS NULL))"
        ),
    ),
    # "One thread per subject" -- partial unique index.
    "uq_threads_dedup_subject": IndexShape(
        unique=True,
        definition=(
            "CREATE UNIQUE INDEX uq_threads_dedup_subject "
            "ON public.threads USING btree "
            "(client, operator_kind, operator_value, subject_type, "
            "subject_id) WHERE (subject_type IS NOT NULL)"
        ),
    ),
    # Arbitrates the race when two callers create the same section:
    # the loser's insert fails on it with a unique violation, which the
    # insert race's one rule (app/core/database.py
    # once_more_on_insert_race) recognizes by its SQLSTATE.
    "uq_sections_key": IndexShape(
        unique=True,
        definition=(
            "CREATE UNIQUE INDEX uq_sections_key ON public.sections "
            "USING btree (key)"
        ),
    ),
    # -- Read-path indexes --
    "ix_messages_thread_created": IndexShape(
        unique=False,
        definition=(
            "CREATE INDEX ix_messages_thread_created "
            "ON public.messages USING btree (thread_id, created_at)"
        ),
    ),
    # The badge's rows and nothing else (H15, migration 0031): sent,
    # unread, by recipient and channel -- get_unread_count and
    # mark_all_read, which probe each row's job for its expiry_at by
    # the primary key (R-5, the KNOWN CEILING on app/engine/service.py
    # _job_not_expired). No waiting delivery is in it, so no probe of
    # "does the job still wait?" can walk it (H14 FIX, KNOWN CEILING on
    # app/engine/service.py first_waiting_delivery).
    "ix_notification_deliveries_unread": IndexShape(
        unique=False,
        definition=(
            "CREATE INDEX ix_notification_deliveries_unread "
            "ON public.notification_deliveries USING btree "
            "(recipient_id, channel) "
            "WHERE (((status)::text = 'sent'::text) AND (read_at IS NULL))"
        ),
    ),
    # Each lane's pick, in pick order (P4-1, migration 0024): equality on
    # lane and status, a range on scheduled_at
    # (app/engine/processor.py process_lane). It replaced the lane-less
    # (status, scheduled_at) of F1.4.
    "ix_notifications_lane_status_scheduled": IndexShape(
        unique=False,
        definition=(
            "CREATE INDEX ix_notifications_lane_status_scheduled "
            "ON public.notifications USING btree (lane, status, scheduled_at)"
        ),
    ),
    # The reminder cancel's select by correlation (PERF-2, migration
    # 0041): app/engine/reminders.py cancel_reminders. Partial -- a job
    # without a correlation is never looked up by it.
    "ix_notifications_correlation": IndexShape(
        unique=False,
        definition=(
            "CREATE INDEX ix_notifications_correlation "
            "ON public.notifications USING btree (correlation) "
            "WHERE (correlation IS NOT NULL)"
        ),
    ),
    # Built for the expiry cleanup's batch select (H5, migration 0023);
    # read by no query since R-1, which removed that cleanup.
    #
    # KNOWN CEILING (acknowledged by design -- R-1, a dead index):
    #   1. Mechanics: no statement reads this index any more -- the
    #      expiry cleanup (cleanup_expired_notifications, in
    #      app/engine/processor.py until R-1) deleted a finished job as
    #      soon as its expiry_at passed, releasing the job's idempotency key
    #      before retention (deploy/INTEGRATION.md section 7), and R-1
    #      removed it; retention (app/engine/service.py
    #      delete_terminal_notifications_batch) is the one deleter of
    #      jobs. Postgres still maintains the index: every insert or
    #      update that leaves a row with an expiry_at in one of the six
    #      outcomes of its predicate (sent, partial_sent, expired,
    #      cancelled, suppressed, no_recipients) writes an index entry
    #      nobody reads, on the hot notifications table.
    #   2. Status: acknowledged by design.
    #   3. Backlog ref: none -- the removal is a migration other than a
    #      new table, which the Customer's order 2 section 2 rules out
    #      for v4.2: its migrations add new tables only.
    #   4. Promotion trigger (observable): the first tag v5.* on primer,
    #      or order 2 section 2 withdrawn.
    #   5. Agreed fix: ONE new migration -- DROP INDEX CONCURRENTLY IF
    #      EXISTS ix_notifications_expired_deletable in an
    #      autocommit_block, migration 0041's form -- and this entry
    #      removed in the same commit.
    #   6. Rejected: dropping it now (order 2 section 2); bringing back
    #      a pass that reads it -- any pass over expired finished jobs
    #      is either a premature delete or a copy of retention.
    # Its existence and definition are held by tests/test_schema_objects.py
    # against pg_indexes, like every entry here.
    "ix_notifications_expired_deletable": IndexShape(
        unique=False,
        definition=(
            "CREATE INDEX ix_notifications_expired_deletable "
            "ON public.notifications USING btree (expiry_at) "
            "WHERE ((expiry_at IS NOT NULL) AND ((status)::text = ANY "
            "((ARRAY['sent'::character varying, "
            "'partial_sent'::character varying, "
            "'expired'::character varying, "
            "'cancelled'::character varying, "
            "'suppressed'::character varying, "
            "'no_recipients'::character varying])::text[])))"
        ),
    ),
    # The deliveries' status, keyed by job (H11, migration 0027) and by
    # delivery id (H12, migration 0029): the same name and leading column
    # as the model's old index on status, and every query that names the
    # job -- the fold's probe "does any still wait?"
    # (app/engine/service.py rollup_notification), the lane's "a delivery
    # is due" -- bounded by it, whatever the planner's statistics say;
    # a portion's selection (deliver_notification, ORDER BY id LIMIT) is
    # read off it in id order, with no sort and no walk of the primary key.
    "ix_notification_deliveries_status": IndexShape(
        unique=False,
        definition=(
            "CREATE INDEX ix_notification_deliveries_status "
            "ON public.notification_deliveries USING btree "
            "(status, notification_id, id)"
        ),
    ),
    # The llm answers past their term, for the purge (P5-1, migration
    # 0026): only rows that still carry a body
    # (app/engine/service.py purge_llm_answers).
    "ix_llm_answers_keep": IndexShape(
        unique=False,
        definition=(
            "CREATE INDEX ix_llm_answers_keep "
            "ON public.llm_answers USING btree (keep_until) "
            "WHERE (body IS NOT NULL)"
        ),
    ),
    # A repeated resource call answers with the row it created (F1.4).
    "uq_messages_idempotency_key": IndexShape(
        unique=True,
        definition=(
            "CREATE UNIQUE INDEX uq_messages_idempotency_key "
            "ON public.messages USING btree (idempotency_key)"
        ),
    ),
    # A message in another language (P5-4, migration 0033): one variant
    # per (message, language); a request per (message, language, job);
    # a repeated write answers with the row it created (F1.4).
    "uq_message_variants_message_locale": IndexShape(
        unique=True,
        definition=(
            "CREATE UNIQUE INDEX uq_message_variants_message_locale "
            "ON public.message_variants USING btree (message_id, locale)"
        ),
    ),
    "uq_message_variants_idempotency_key": IndexShape(
        unique=True,
        definition=(
            "CREATE UNIQUE INDEX uq_message_variants_idempotency_key "
            "ON public.message_variants USING btree (idempotency_key)"
        ),
    ),
    "uq_message_variant_requests_job": IndexShape(
        unique=True,
        definition=(
            "CREATE UNIQUE INDEX uq_message_variant_requests_job "
            "ON public.message_variant_requests USING btree "
            "(message_id, locale, job_id)"
        ),
    ),
    "uq_message_variant_requests_idempotency_key": IndexShape(
        unique=True,
        definition=(
            "CREATE UNIQUE INDEX uq_message_variant_requests_idempotency_key "
            "ON public.message_variant_requests USING btree (idempotency_key)"
        ),
    ),
    "uq_threads_idempotency_key": IndexShape(
        unique=True,
        definition=(
            "CREATE UNIQUE INDEX uq_threads_idempotency_key "
            "ON public.threads USING btree (idempotency_key)"
        ),
    ),
    "ix_threads_activity": IndexShape(
        unique=False,
        definition=(
            "CREATE INDEX ix_threads_activity ON public.threads "
            "USING btree (COALESCE(last_message_at, created_at) DESC, "
            "id DESC)"
        ),
    ),
    # The client's thread list (MSG-1, migration 0034): the client's
    # threads in the list's own order -- measured, not assumed.
    "ix_threads_client_activity": IndexShape(
        unique=False,
        definition=(
            "CREATE INDEX ix_threads_client_activity ON public.threads "
            "USING btree (client, COALESCE(last_message_at, created_at) DESC, "
            "id DESC)"
        ),
    ),
    "ix_threads_close_notify_pending": IndexShape(
        unique=False,
        definition=(
            "CREATE INDEX ix_threads_close_notify_pending "
            "ON public.threads USING btree (close_notify_pending_at) "
            "WHERE (close_notify_pending_at IS NOT NULL)"
        ),
    ),
    # The path of one job in order (P2-1, migration 0017); also the
    # lookup of the ON DELETE CASCADE from notifications.
    "ix_transitions_path": IndexShape(
        unique=False,
        definition=(
            "CREATE INDEX ix_transitions_path "
            "ON public.notification_transitions USING btree "
            "(notification_id, id)"
        ),
    ),
    # Forgetting clears provider_text by recipient (withdraw_recipient):
    # only rows that carry text are indexed.
    "ix_transitions_forgetting": IndexShape(
        unique=False,
        definition=(
            "CREATE INDEX ix_transitions_forgetting "
            "ON public.notification_transitions USING btree "
            "(recipient_id) WHERE (provider_text IS NOT NULL)"
        ),
    ),
    # Channel health over a window (P2-4, migration 0018): channel rows
    # only, a range over `at`, the grouped columns carried in the index.
    "ix_transitions_channel_window": IndexShape(
        unique=False,
        definition=(
            "CREATE INDEX ix_transitions_channel_window "
            "ON public.notification_transitions USING btree (at) "
            "INCLUDE (channel, outcome, failure_class) "
            "WHERE ((subject)::text = 'channel'::text)"
        ),
    ),
    # The changes feed's order from a cursor (P2-3, migration 0019).
    "ix_transitions_changes": IndexShape(
        unique=False,
        definition=(
            "CREATE INDEX ix_transitions_changes "
            "ON public.notification_transitions USING btree (xact_id, id) "
            "INCLUDE (notification_id)"
        ),
    ),
    # The lookup of the ON DELETE CASCADE from notifications into the
    # reverse outbox (P3-1, migration 0020).
    "ix_push_outbox_notification": IndexShape(
        unique=False,
        definition=(
            "CREATE INDEX ix_push_outbox_notification "
            "ON public.push_outbox USING btree (notification_id)"
        ),
    ),
    # The address book listing's keyset order (P2-4, migration 0018).
    "ix_recipients_book": IndexShape(
        unique=False,
        definition=(
            "CREATE INDEX ix_recipients_book ON public.recipients "
            "USING btree (created_at, id)"
        ),
    ),
    "ix_threads_operator_user": IndexShape(
        unique=False,
        definition=(
            "CREATE INDEX ix_threads_operator_user ON public.threads "
            "USING btree (operator_value) "
            "WHERE ((operator_kind)::text = 'user'::text)"
        ),
    ),
    # The windows of the limits of a code's attempt (A-2, migration
    # 0043, app/login/codes.py start_code): equality on the key, a range
    # on created_at. The address's and the IP's by the surface between them
    # (migration 0067): the rows the door may write under the product's key
    # are not walked by the product's start; a link's rows are the
    # product's alone. The two of a key that may be NULL are partial -- a
    # row without one is never looked up by it.
    "ix_login_codes_address_window": IndexShape(
        unique=False,
        definition=(
            "CREATE INDEX ix_login_codes_address_window "
            "ON public.login_codes USING btree "
            "(address_key, surface, created_at)"
        ),
    ),
    "ix_login_codes_link_window": IndexShape(
        unique=False,
        definition=(
            "CREATE INDEX ix_login_codes_link_window "
            "ON public.login_codes USING btree (link_key_hash, created_at) "
            "WHERE (link_key_hash IS NOT NULL)"
        ),
    ),
    "ix_login_codes_ip_window": IndexShape(
        unique=False,
        definition=(
            "CREATE INDEX ix_login_codes_ip_window "
            "ON public.login_codes USING btree (ip_key, surface, created_at) "
            "WHERE (ip_key IS NOT NULL)"
        ),
    ),
    # At most one current and one next signing key (O-4, migration 0051):
    # what keeps two signers apart, whatever the advisory lock of
    # app/oauth/keys.py ensure_keys does.
    "uq_oauth_signing_keys_live": IndexShape(
        unique=True,
        definition=(
            "CREATE UNIQUE INDEX uq_oauth_signing_keys_live "
            "ON public.oauth_signing_keys USING btree (state) "
            "WHERE ((state)::text = ANY ((ARRAY['current'::character varying, "
            "'next'::character varying])::text[]))"
        ),
    ),
    # A person's events by Telegram's time (TI-2, migration 0062): the limit
    # a minute (app/inbound/events.py) and the forgetting.
    "ix_inbound_events_person_at": IndexShape(
        unique=False,
        definition=(
            "CREATE INDEX ix_inbound_events_person_at "
            "ON public.inbound_events USING btree (telegram_id, at)"
        ),
    ),
    # The copies not ended, by when they are due (TI-3, migration 0063).
    "ix_inbound_copies_due": IndexShape(
        unique=False,
        definition=(
            "CREATE INDEX ix_inbound_copies_due "
            "ON public.inbound_copies USING btree (due_at) "
            "WHERE ((outcome)::text = 'pending'::text)"
        ),
    ),
    # One row per message of a bot's chat (TI-4, migration 0064), and the
    # look-up of a press (app/telegram/messages.py pressed_message).
    "uq_telegram_messages_place": IndexShape(
        unique=True,
        definition=(
            "CREATE UNIQUE INDEX uq_telegram_messages_place "
            "ON public.telegram_messages USING btree "
            "(bot_id, chat_id, message_id)"
        ),
    ),
}

# Migration-owned CHECK constraints. NOT in the filter list above, and
# the absence is deliberate: alembic does not compare CHECK constraints
# at all, so include_object is never called for one and an entry there
# would guard against something that cannot happen. If a future alembic
# starts comparing them, `alembic check` in CI turns red and names the
# object itself -- the detector covers that blind spot on its own.
#
# It IS in the existence list, because that test asks the database
# rather than the comparison, and so does not care what alembic
# compares. Migration 0006 lists this CHECK in the same docstring as
# the indexes: its author treated it as an invariant of equal standing,
# and today nothing whatsoever would notice if a migration dropped it.
MIGRATION_OWNED_CHECKS = frozenset({
    # A half subject_ref (one column set, the other NULL) is forbidden.
    "ck_threads_subject_ref_both_or_neither",
    # A failed delivery without a failure class cannot exist (F1.3).
    "ck_deliveries_failure_class",
    # A wait reason without a time (or the reverse) cannot exist (F1.3).
    "ck_deliveries_wait_reason",
    # "No value" is NULL, never a blank string or a zero (F1.4).
    "ck_recipients_locale_not_blank",
    "ck_recipients_email_not_blank",
    "ck_recipients_timezone_not_blank",
    "ck_recipients_telegram_id_not_zero",
    "ck_recipients_version_not_negative",
    # A tombstone keeps nothing that reaches the person (F1.4).
    "ck_recipients_tombstone",
    # A pipeline failure is recorded whole -- count, step and place --
    # or not at all; a gate stands only behind a recorded one (T12).
    "ck_notifications_pipeline",
    "ck_notifications_pipeline_gate",
    # Only a job being processed is in a call to a model (RS1, migration
    # 0069): an outcome takes the lease with it.
    "ck_notifications_attempt_until",
    # The journal (P2-1, migration 0017): a row's shape follows its
    # subject; a wait has both its reason and its time or neither; the
    # provider's words only on a channel row and never blank; no blank
    # error; no negative attempt.
    "ck_transitions_subject_shape",
    "ck_transitions_wait",
    "ck_transitions_provider_text",
    "ck_transitions_error_not_blank",
    "ck_transitions_attempt_not_negative",
    # The template's unresolved paths only on a channel's `accepted`
    # row, and never an empty array (TPL-1, migration 0040).
    "ck_transitions_template_unresolved",
    # What a job pushes is one of the three PushOn values, never NULL
    # (P3-1, migration 0020).
    "ck_notifications_push_on",
    # A job's retry ceiling and backoff base are within the settings'
    # own ranges, never NULL (H1, migration 0021).
    "ck_notifications_retry_max_attempts",
    "ck_notifications_retry_backoff_seconds",
    # Whether a job waits for the recipient's schedule is one of the
    # two RecipientSchedule values, never NULL (H3, migration 0022).
    "ck_notifications_recipient_schedule",
    # A job's lane is one of the four Lane values, never NULL (P4-1,
    # migration 0024).
    "ck_notifications_lane",
    # A job of an llm type has no letter for people and no audience; any
    # other job has all four (P5-1, migration 0026).
    "ck_notifications_letter_by_kind",
    # The llm channel's delivery has no recipient (P5-1, migration
    # 0026); an email may have none -- a letter to an address outside the
    # address book (A-3, migration 0045); every other channel has one.
    "ck_deliveries_recipient_by_channel",
    # A signed link to an audio body never outlives its letter (P5-2,
    # migration 0028).
    "ck_llm_calls_audio_with_letter",
    # A JSONB value is never the JSON value null -- empty is SQL NULL
    # (H13, migration 0030; app/core/database.py JSON_VALUE).
    "ck_notifications_channels_not_json_null",
    "ck_notifications_action_data_not_json_null",
    "ck_recipients_allowed_windows_not_json_null",
    "ck_llm_calls_sets_not_json_null",
    "ck_llm_calls_letter_not_json_null",
    "ck_llm_calls_audio_not_json_null",
    "ck_inbound_events_payload_not_json_null",
    # A signed link to the product's storage never outlives its copy (TI-3,
    # migration 0063).
    "ck_inbound_copies_link_while_pending",
    # The buttons of a Telegram message (TI-4, migration 0064): on the job
    # SQL NULL or a value; the one press only of a `one_shot` message.
    "ck_notifications_telegram_not_json_null",
    "ck_telegram_messages_pressed",
    # What a message sent is (TI-5, migration 0065).
    "ck_telegram_messages_sent_as",
    # A variant and its request (P5-4, migration 0033): a language is a
    # token of one form; a job key is never blank; a variant is exactly
    # one of its three forms, and its text is never blank.
    "ck_message_variant_requests_locale",
    "ck_message_variant_requests_job_key",
    "ck_message_variants_locale",
    "ck_message_variants_source_locale",
    "ck_message_variants_job_key",
    "ck_message_variants_body",
    "ck_message_variants_form",
    # A thread's revision starts at 1 and only climbs (RV-1, migration
    # 0035): an insert that bypasses the default cannot start it lower.
    "ck_threads_revision_positive",
    # The product's own email on a job (EM-1, migration 0036): SQL NULL
    # or an object of subject, text and an optional html, none blank.
    "ck_notifications_email_not_json_null",
    "ck_notifications_email_form",
    # A sign-in attempt (L-2, migration 0042): the one provider; a
    # fingerprint of the state, never the state; the verifier there
    # exactly while the attempt is not taken.
    "ck_login_attempts_provider",
    "ck_login_attempts_state_hash",
    # Whose attempt it is (migration 0067): the product's or the door's.
    "ck_login_attempts_surface",
    "ck_login_attempts_verifier_until_taken",
    # A code's attempt (A-2, migration 0043): one of the four purposes;
    # fingerprints and HMACs, never the attempt, the code, the IP or a
    # link's key; a link's key exactly for a link and its label exactly
    # while a link is open; the code's HMAC and the address exactly
    # while the attempt is neither taken nor dead; dead exactly at five
    # wrong codes; never taken and dead.
    "ck_login_codes_purpose",
    "ck_login_codes_attempt_hash",
    "ck_login_codes_address_key",
    "ck_login_codes_link_key_hash",
    "ck_login_codes_ip_key",
    "ck_login_codes_code_hash",
    "ck_login_codes_link",
    "ck_login_codes_label",
    "ck_login_codes_open",
    "ck_login_codes_address",
    "ck_login_codes_failures",
    "ck_login_codes_one_end",
    # Whose attempt it is (migration 0066): the product's or the door's.
    "ck_login_codes_surface",
    # The letter of a sign-in by a code (A-3, migration 0045): the
    # address and the masked code together -- both cleared at the job's
    # outcome --, six digits, a label only beside an address. 0045 also
    # widened ck_deliveries_recipient_by_channel and
    # ck_transitions_subject_shape (listed above): the email channel may
    # go without a recipient.
    "ck_login_letters_cleared",
    "ck_login_letters_code",
    "ck_login_letters_label",
    # A recipient's switch-off of an outside channel (G1, migration
    # 0046): one of app/core/channels.py OUTSIDE_CHANNELS -- the inbox
    # cannot be switched off.
    "ck_channel_opt_outs_channel",
    # The inbox text of an in_app delivery (E, migration 0047): a row
    # holds at least one field of the sheet -- none would be no row.
    "ck_in_app_texts_some",
    # A product's letter to an address (G2, migration 0048): the address,
    # while kept, is not empty.
    "ck_address_letters_address",
    # The HTML of a letter's content (M-3, migration 0049): not empty.
    "ck_email_contents_html",
    # The copy of an AI client's document (O-5, migration 0050): at least
    # one redirect_uri, as a document must have to be kept.
    "ck_oauth_client_documents_redirect_uris",
    # A signing key (O-4, migration 0051): one of the three states, the
    # times of its state, a kid and a point of 43 characters.
    "ck_oauth_signing_keys_state",
    "ck_oauth_signing_keys_times",
    "ck_oauth_signing_keys_public",
    # A role of a recipient (O-3, migration 0052): the form of a name of
    # the AI clients' door.
    "ck_recipient_roles_role",
    # A request of /authorize kept (O-6, migration 0053): its key, its code
    # challenge, its state when given, and a time it expires after it was
    # made.
    "ck_oauth_authorization_requests_key",
    "ck_oauth_authorization_requests_challenge",
    "ck_oauth_authorization_requests_state",
    "ck_oauth_authorization_requests_times",
    # A session of the door's page (O-6b, migration 0054): its key, its
    # request's key, and its 30 minutes.
    "ck_oauth_sessions_key",
    "ck_oauth_sessions_request",
    "ck_oauth_sessions_lifetime",
    # A code of authorization (O-7, migration 0055): its key, its code
    # challenge, and its 60 seconds.
    "ck_oauth_authorization_codes_key",
    "ck_oauth_authorization_codes_challenge",
    "ck_oauth_authorization_codes_lifetime",
    # A connection of an AI client (O-8, migration 0056): a right at
    # least, revoked after it was made; its refresh tokens: their key,
    # their 30 days, used after they were made.
    "ck_oauth_connections_scopes",
    "ck_oauth_connections_revoked",
    "ck_oauth_refresh_tokens_key",
    "ck_oauth_refresh_tokens_lifetime",
    "ck_oauth_refresh_tokens_used",
})


@dataclass(frozen=True)
class TriggerShape:
    """What a trigger must BE: its definition as the catalog prints it
    (pg_get_triggerdef) and the source of the function it runs (prosrc,
    whitespace-trimmed). The function is pinned with the trigger because
    a trigger that fires a function which no longer does the job is a
    trigger in name only."""

    definition: str
    function: str
    source: str


# THE TRIGGERS THE MIGRATIONS OWN. A third list, because neither the
# comparison nor the two lists above see a trigger or a function:
# `alembic check` never reflects them, so nothing but the suite asking
# the catalogs directly (tests/test_schema_objects.py) notices one gone
# or changed. RV-1 brought the first.
MIGRATION_OWNED_TRIGGERS: dict[str, TriggerShape] = {
    # Every UPDATE of a threads row raises its revision by one, whoever
    # writes it (app/messaging/models.py Thread.revision, migration
    # 0035).
    "threads_revision": TriggerShape(
        definition=(
            "CREATE TRIGGER threads_revision BEFORE UPDATE ON public.threads "
            "FOR EACH ROW EXECUTE FUNCTION threads_revision_next()"
        ),
        function="threads_revision_next",
        source="BEGIN NEW.revision := OLD.revision + 1; RETURN NEW; END",
    ),
    # A code's attempt taken or dead keeps no address, no label and no
    # HMAC of its code, whoever ends it (app/login/codes.py, migration
    # 0066): the door's role has no right to write them.
    "login_codes_erased": TriggerShape(
        definition=(
            "CREATE TRIGGER login_codes_erased BEFORE UPDATE ON "
            "public.login_codes FOR EACH ROW WHEN (((new.taken_at IS NOT "
            "NULL) OR (new.exhausted_at IS NOT NULL))) "
            "EXECUTE FUNCTION login_codes_erase()"
        ),
        function="login_codes_erase",
        source=(
            "BEGIN NEW.address := NULL; NEW.link_label := NULL; "
            "NEW.code_hash := NULL; RETURN NEW; END"
        ),
    ),
    # An attempt of a sign-in through Telegram taken keeps no verifier,
    # whoever takes it (app/login/attempts.py, migration 0067).
    "login_attempts_erased": TriggerShape(
        definition=(
            "CREATE TRIGGER login_attempts_erased BEFORE UPDATE ON "
            "public.login_attempts FOR EACH ROW WHEN ((new.taken_at IS NOT "
            "NULL)) EXECUTE FUNCTION login_attempts_erase()"
        ),
        function="login_attempts_erase",
        source="BEGIN NEW.code_verifier := NULL; RETURN NEW; END",
    ),
    # A job of a sign-in's letter is committed with its row of
    # login_letters, an address in it (app/engine/login_letter.py,
    # migration 0068): without one every attempt of the job failed.
    # KNOWN CEILING: `pg_dump --data-only` loaded into a schema already there
    # is refused by it -- a letter whose outcome erased its address always,
    # one with its address when the tables are loaded each in a transaction
    # of its own. A full dump makes the triggers after the data and loads;
    # a data-only one is made with --disable-triggers.
    "login_letter_there": TriggerShape(
        definition=(
            "CREATE CONSTRAINT TRIGGER login_letter_there AFTER INSERT ON "
            "public.notifications DEFERRABLE INITIALLY DEFERRED FOR EACH ROW "
            "WHEN (((new.type)::text = 'login.email_code'::text)) "
            "EXECUTE FUNCTION login_letter_there()"
        ),
        function="login_letter_there",
        source=(
            "BEGIN IF NOT EXISTS (SELECT 1 FROM public.login_letters l "
            "WHERE l.notification_id = NEW.id AND l.address IS NOT NULL) "
            "THEN RAISE EXCEPTION 'the job of a sign-in''s letter without "
            "its row of login_letters' USING ERRCODE = 'integrity_constraint_"
            "violation', CONSTRAINT = 'login_letter_there'; END IF; "
            "RETURN NULL; END"
        ),
    ),
}

# Everything the schema must carry although the metadata never mentions
# it. The suite walks this set against the live catalogs.
MIGRATION_OWNED_INVARIANTS = (
    frozenset(MIGRATION_OWNED_INDEXES) | MIGRATION_OWNED_CHECKS
)


def include_object(
    object_: SchemaItem,
    name: str | None,
    type_: str,
    reflected: bool,
    compare_to: Any,
) -> bool:
    """Autogenerate filter: hide migration-owned objects from the diff.

    Only REFLECTED objects are muted -- that is, objects read out of the
    database. An object of the same name arriving from the metadata
    would mean somebody moved the declaration into __table_args__, and
    that belongs in the diff rather than in this silence.
    """
    return not (
        type_ == "index"
        and reflected
        and name in MIGRATION_OWNED_INDEXES
    )
