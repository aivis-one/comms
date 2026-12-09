# ruff: noqa: E501 -- DDL as pg_dump renders it, one statement per string
"""The schema of comms at revision 0049_email_contents, created whole.

Revision ID: 0049_email_contents
Revises: (none -- the base revision)
Create Date: 2026-12-03

THE BASE REVISION. It creates every table, column, default, index (the
partial ones too), constraint, sequence, function and trigger of the
schema at 0049_email_contents on an EMPTY database, as the DDL pg_dump
renders of that schema, statement by statement, in its order. Every
live database stands at this revision or later: alembic does not run
it there, and the steps after it (0050 on) start from the same schema
either way.

It imports nothing of app: the statements are the schema, not the
models of the day. The objects the models do not declare -- the
partial and unique indexes, the CHECKs, the trigger -- are the ones
app/core/schema_objects.py names; `alembic check` compares the rest.

NO DOWNGRADE. Below the base there is no schema to go back to, and a
release of comms is rolled back by restoring the dump taken before it
(migrations/env.py).
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0049_email_contents"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_SCHEMA: tuple[str, ...] = (
    r"""CREATE FUNCTION public.threads_revision_next() RETURNS trigger
    LANGUAGE plpgsql
    AS $$ BEGIN NEW.revision := OLD.revision + 1; RETURN NEW; END $$""",
    r"""CREATE TABLE public.address_letters (
    notification_id uuid NOT NULL,
    address character varying(320),
    language character varying(3) NOT NULL,
    CONSTRAINT ck_address_letters_address CHECK (((address IS NULL) OR ((address)::text <> ''::text)))
)""",
    r"""CREATE TABLE public.category_mutes (
    recipient_id uuid NOT NULL,
    category character varying(50) NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
)""",
    r"""CREATE TABLE public.channel_opt_outs (
    recipient_id uuid NOT NULL,
    channel character varying(20) NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_channel_opt_outs_channel CHECK ((channel IN ('email', 'telegram')))
)""",
    r"""CREATE TABLE public.email_contents (
    notification_id uuid NOT NULL,
    html text NOT NULL,
    CONSTRAINT ck_email_contents_html CHECK ((html <> ''::text))
)""",
    r"""CREATE TABLE public.first_with_address_jobs (
    notification_id uuid NOT NULL
)""",
    r"""CREATE TABLE public.group_memberships (
    group_key character varying(100) NOT NULL,
    recipient_id uuid NOT NULL
)""",
    r"""CREATE TABLE public.in_app_texts (
    delivery_id uuid NOT NULL,
    title text,
    body text,
    CONSTRAINT ck_in_app_texts_some CHECK (((title IS NOT NULL) OR (body IS NOT NULL)))
)""",
    r"""CREATE TABLE public.intake_outcomes (
    id uuid NOT NULL,
    idempotency_key character varying(200) NOT NULL,
    fingerprint character varying(64) NOT NULL,
    outcome character varying(30) NOT NULL,
    reason character varying(2000) NOT NULL,
    notification_id uuid,
    received_at timestamp with time zone DEFAULT now() NOT NULL
)""",
    r"""CREATE TABLE public.llm_answers (
    notification_id uuid NOT NULL,
    body text,
    answered_set character varying(64) NOT NULL,
    answered_provider character varying(200),
    answered_model character varying(200),
    answered_at timestamp with time zone NOT NULL,
    keep_until timestamp with time zone NOT NULL,
    audio_hash character varying(64)
)""",
    r"""CREATE TABLE public.llm_calls (
    notification_id uuid NOT NULL,
    sets jsonb NOT NULL,
    letter jsonb,
    letter_hash character varying(64) NOT NULL,
    answer_keep_seconds integer NOT NULL,
    audio jsonb,
    CONSTRAINT ck_llm_calls_audio_not_json_null CHECK ((jsonb_typeof(audio) <> 'null'::text)),
    CONSTRAINT ck_llm_calls_audio_with_letter CHECK (((audio IS NULL) OR (letter IS NOT NULL))),
    CONSTRAINT ck_llm_calls_letter_not_json_null CHECK ((jsonb_typeof(letter) <> 'null'::text)),
    CONSTRAINT ck_llm_calls_sets_not_json_null CHECK ((jsonb_typeof(sets) <> 'null'::text))
)""",
    r"""CREATE TABLE public.login_attempts (
    state_hash character varying(64) NOT NULL,
    provider character varying(16) NOT NULL,
    redirect_uri character varying(2048) NOT NULL,
    code_verifier character varying(128),
    bot_access boolean NOT NULL,
    created_at timestamp with time zone NOT NULL,
    expires_at timestamp with time zone NOT NULL,
    taken_at timestamp with time zone,
    CONSTRAINT ck_login_attempts_provider CHECK (((provider)::text = 'telegram'::text)),
    CONSTRAINT ck_login_attempts_state_hash CHECK (((state_hash)::text ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT ck_login_attempts_verifier_until_taken CHECK (((taken_at IS NULL) = (code_verifier IS NOT NULL)))
)""",
    r"""CREATE TABLE public.login_codes (
    attempt_hash character varying(64) NOT NULL,
    purpose character varying(8) NOT NULL,
    address character varying(320),
    address_key character varying(64) NOT NULL,
    link_label character varying(200),
    link_key_hash character varying(64),
    ip_key character varying(64),
    code_hash character varying(64),
    failures integer NOT NULL,
    created_at timestamp with time zone NOT NULL,
    expires_at timestamp with time zone NOT NULL,
    taken_at timestamp with time zone,
    exhausted_at timestamp with time zone,
    CONSTRAINT ck_login_codes_address CHECK (((code_hash IS NULL) = (address IS NULL))),
    CONSTRAINT ck_login_codes_address_key CHECK (((address_key)::text ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT ck_login_codes_attempt_hash CHECK (((attempt_hash)::text ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT ck_login_codes_code_hash CHECK (((code_hash)::text ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT ck_login_codes_failures CHECK (((failures BETWEEN 0 AND 5) AND ((failures = 5) = (exhausted_at IS NOT NULL)))),
    CONSTRAINT ck_login_codes_ip_key CHECK (((ip_key)::text ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT ck_login_codes_label CHECK (((((purpose)::text = 'link'::text) AND (address IS NOT NULL)) = (link_label IS NOT NULL))),
    CONSTRAINT ck_login_codes_link CHECK ((((purpose)::text = 'link'::text) = (link_key_hash IS NOT NULL))),
    CONSTRAINT ck_login_codes_link_key_hash CHECK (((link_key_hash)::text ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT ck_login_codes_one_end CHECK (((taken_at IS NULL) OR (exhausted_at IS NULL))),
    CONSTRAINT ck_login_codes_open CHECK ((((taken_at IS NULL) AND (exhausted_at IS NULL)) = (code_hash IS NOT NULL))),
    CONSTRAINT ck_login_codes_purpose CHECK ((purpose IN ('sign_in', 'verify', 'reset', 'link')))
)""",
    r"""CREATE TABLE public.login_letters (
    notification_id uuid NOT NULL,
    address character varying(320),
    code character varying(6),
    link_label character varying(200),
    language character varying(3) NOT NULL,
    CONSTRAINT ck_login_letters_cleared CHECK (((address IS NULL) = (code IS NULL))),
    CONSTRAINT ck_login_letters_code CHECK (((code)::text ~ '^[0-9]{6}$'::text)),
    CONSTRAINT ck_login_letters_label CHECK (((link_label IS NULL) OR (address IS NOT NULL)))
)""",
    r"""CREATE TABLE public.message_variant_requests (
    id uuid NOT NULL,
    message_id uuid NOT NULL,
    locale character varying(8) NOT NULL,
    job_key character varying(200) NOT NULL,
    idempotency_key character varying(200) NOT NULL,
    fingerprint character varying(64) NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    job_id uuid NOT NULL,
    CONSTRAINT ck_message_variant_requests_job_key CHECK ((btrim((job_key)::text) <> ''::text)),
    CONSTRAINT ck_message_variant_requests_locale CHECK (((locale)::text ~ '^[A-Za-z0-9_-]{1,8}$'::text))
)""",
    r"""CREATE TABLE public.message_variants (
    id uuid NOT NULL,
    message_id uuid NOT NULL,
    locale character varying(8) NOT NULL,
    job_key character varying(200) NOT NULL,
    idempotency_key character varying(200) NOT NULL,
    fingerprint character varying(64) NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    source_locale character varying(8),
    body character varying(5000),
    declined boolean NOT NULL,
    answered_provider character varying(200),
    answered_model character varying(200),
    CONSTRAINT ck_message_variants_body CHECK (((body IS NULL) OR (btrim((body)::text) <> ''::text))),
    CONSTRAINT ck_message_variants_form CHECK ((((NOT declined) AND (body IS NOT NULL) AND (source_locale IS NOT NULL) AND ((source_locale)::text <> (locale)::text)) OR ((NOT declined) AND (body IS NULL) AND ((source_locale)::text = (locale)::text)) OR (declined AND (body IS NULL) AND ((source_locale IS NULL) OR ((source_locale)::text <> (locale)::text))))),
    CONSTRAINT ck_message_variants_job_key CHECK ((btrim((job_key)::text) <> ''::text)),
    CONSTRAINT ck_message_variants_locale CHECK (((locale)::text ~ '^[A-Za-z0-9_-]{1,8}$'::text)),
    CONSTRAINT ck_message_variants_source_locale CHECK (((source_locale IS NULL) OR ((source_locale)::text ~ '^[A-Za-z0-9_-]{1,8}$'::text)))
)""",
    r"""CREATE TABLE public.messages (
    id uuid NOT NULL,
    thread_id uuid NOT NULL,
    sender uuid NOT NULL,
    body character varying(5000) NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    idempotency_key character varying(200) NOT NULL,
    fingerprint character varying(64) NOT NULL
)""",
    r"""CREATE TABLE public.notification_deliveries (
    id uuid NOT NULL,
    notification_id uuid NOT NULL,
    recipient_id uuid,
    channel character varying(20) NOT NULL,
    status character varying(20) DEFAULT 'pending'::character varying NOT NULL,
    sent_at timestamp with time zone,
    read_at timestamp with time zone,
    attempts integer DEFAULT 0 NOT NULL,
    error_message character varying(2000),
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    next_retry_at timestamp with time zone,
    rate_limit_deferrals smallint DEFAULT '0'::smallint NOT NULL,
    failure_class character varying(30),
    wait_reason character varying(30),
    CONSTRAINT ck_deliveries_failure_class CHECK (((((status)::text = 'failed'::text) AND (failure_class IS NOT NULL) AND (failure_class IN ('transient_exhausted', 'message_rejected', 'configuration', 'no_address', 'pipeline'))) OR (((status)::text <> 'failed'::text) AND (failure_class IS NULL)))),
    CONSTRAINT ck_deliveries_recipient_by_channel CHECK (
CASE channel
    WHEN 'llm'::text THEN (recipient_id IS NULL)
    WHEN 'email'::text THEN true
    ELSE (recipient_id IS NOT NULL)
END),
    CONSTRAINT ck_deliveries_wait_reason CHECK ((((next_retry_at IS NULL) AND (wait_reason IS NULL)) OR ((next_retry_at IS NOT NULL) AND ((status)::text = 'pending'::text) AND (wait_reason IS NOT NULL) AND (wait_reason IN ('recipient_schedule', 'provider_rate_limit', 'transient_backoff')))))
)""",
    r"""CREATE TABLE public.notification_transitions (
    id bigint NOT NULL,
    xact_id xid8 DEFAULT pg_current_xact_id() NOT NULL,
    notification_id uuid NOT NULL,
    recipient_id uuid,
    channel character varying(20),
    subject character varying(10) NOT NULL,
    step character varying(20) NOT NULL,
    outcome character varying(30) NOT NULL,
    attempt integer NOT NULL,
    wait_reason character varying(30),
    wait_until timestamp with time zone,
    failure_class character varying(30),
    category character varying(50),
    error character varying(300),
    provider_text character varying(2000),
    at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    template_unresolved text[],
    CONSTRAINT ck_transitions_attempt_not_negative CHECK ((attempt >= 0)),
    CONSTRAINT ck_transitions_error_not_blank CHECK (((error IS NULL) OR ((error)::text <> ''::text))),
    CONSTRAINT ck_transitions_provider_text CHECK (((provider_text IS NULL) OR (((subject)::text = 'channel'::text) AND ((provider_text)::text <> ''::text)))),
    CONSTRAINT ck_transitions_subject_shape CHECK (((((subject)::text = 'job'::text) AND (recipient_id IS NULL) AND (channel IS NULL)) OR ((subject IS NOT NULL) AND (subject IN ('delivery', 'channel')) AND (channel IS NOT NULL) AND
CASE channel
    WHEN 'llm'::text THEN (recipient_id IS NULL)
    WHEN 'email'::text THEN true
    ELSE (recipient_id IS NOT NULL)
END) OR (((subject)::text = 'gate'::text) AND (recipient_id IS NOT NULL) AND (channel IS NULL)))),
    CONSTRAINT ck_transitions_template_unresolved CHECK (((template_unresolved IS NULL) OR (((subject)::text = 'channel'::text) AND ((outcome)::text = 'accepted'::text) AND (cardinality(template_unresolved) >= 1)))),
    CONSTRAINT ck_transitions_wait CHECK ((((wait_reason IS NULL) AND (wait_until IS NULL)) OR ((wait_reason IS NOT NULL) AND (wait_until IS NOT NULL))))
)""",
    r"""ALTER TABLE public.notification_transitions ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME public.notification_transitions_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
)""",
    r"""CREATE TABLE public.notifications (
    id uuid NOT NULL,
    type character varying(50) NOT NULL,
    title character varying(500),
    body character varying(5000),
    target_type character varying(20),
    target_value character varying(200),
    action_data jsonb,
    scheduled_at timestamp with time zone DEFAULT now() NOT NULL,
    expiry_at timestamp with time zone,
    status character varying(20) DEFAULT 'pending'::character varying NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    idempotency_key character varying(200) NOT NULL,
    fingerprint character varying(64) NOT NULL,
    channels jsonb NOT NULL,
    correlation character varying(200),
    expiry_layer character varying(20) NOT NULL,
    category character varying(50),
    pipeline_attempts integer DEFAULT 0 NOT NULL,
    pipeline_retry_at timestamp with time zone,
    pipeline_step character varying(10),
    pipeline_error character varying(300),
    push_on character varying(24) NOT NULL,
    retry_max_attempts integer NOT NULL,
    retry_backoff_seconds integer NOT NULL,
    recipient_schedule character varying(16) NOT NULL,
    lane character varying(16) NOT NULL,
    email jsonb,
    CONSTRAINT ck_notifications_action_data_not_json_null CHECK ((jsonb_typeof(action_data) <> 'null'::text)),
    CONSTRAINT ck_notifications_channels_not_json_null CHECK ((jsonb_typeof(channels) <> 'null'::text)),
    CONSTRAINT ck_notifications_email_form CHECK (((email IS NULL) OR (jsonb_typeof(email) = 'null'::text) OR ((jsonb_typeof(email) = 'object'::text) AND ((email - ARRAY['subject'::text, 'text'::text, 'html'::text]) = '{}'::jsonb) AND (jsonb_typeof((email -> 'subject'::text)) = 'string'::text) AND ((email ->> 'subject'::text) ~ '\S'::text) AND (jsonb_typeof((email -> 'text'::text)) = 'string'::text) AND ((email ->> 'text'::text) ~ '\S'::text) AND ((NOT (email ? 'html'::text)) OR ((jsonb_typeof((email -> 'html'::text)) = 'string'::text) AND ((email ->> 'html'::text) ~ '\S'::text)))))),
    CONSTRAINT ck_notifications_email_not_json_null CHECK ((jsonb_typeof(email) <> 'null'::text)),
    CONSTRAINT ck_notifications_lane CHECK (((lane IS NOT NULL) AND (lane IN ('interactive', 'critical', 'normal', 'bulk')))),
    CONSTRAINT ck_notifications_letter_by_kind CHECK (
CASE
    WHEN (channels = '["llm"]'::jsonb) THEN ((title IS NULL) AND (body IS NULL) AND (target_type IS NULL) AND (target_value IS NULL))
    ELSE ((title IS NOT NULL) AND (body IS NOT NULL) AND (target_type IS NOT NULL) AND (target_value IS NOT NULL))
END),
    CONSTRAINT ck_notifications_pipeline CHECK ((((pipeline_attempts = 0) AND (pipeline_step IS NULL) AND (pipeline_error IS NULL)) OR ((pipeline_attempts > 0) AND (pipeline_step IS NOT NULL) AND (pipeline_step IN ('lock', 'resolve', 'deliver', 'rollup', 'commit')) AND (pipeline_error IS NOT NULL)))),
    CONSTRAINT ck_notifications_pipeline_gate CHECK (((pipeline_retry_at IS NULL) OR (pipeline_attempts > 0))),
    CONSTRAINT ck_notifications_push_on CHECK (((push_on IS NOT NULL) AND (push_on IN ('outcome', 'outcome_and_deferral', 'none')))),
    CONSTRAINT ck_notifications_recipient_schedule CHECK (((recipient_schedule IS NOT NULL) AND (recipient_schedule IN ('respect', 'bypass')))),
    CONSTRAINT ck_notifications_retry_backoff_seconds CHECK (((retry_backoff_seconds IS NOT NULL) AND (retry_backoff_seconds BETWEEN 0 AND 86400))),
    CONSTRAINT ck_notifications_retry_max_attempts CHECK (((retry_max_attempts IS NOT NULL) AND (retry_max_attempts BETWEEN 1 AND 100)))
)""",
    r"""CREATE TABLE public.push_outbox (
    id bigint NOT NULL,
    notification_id uuid NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
)""",
    r"""ALTER TABLE public.push_outbox ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME public.push_outbox_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
)""",
    r"""CREATE TABLE public.recipients (
    id uuid NOT NULL,
    telegram_id bigint,
    email character varying(320),
    locale character varying(8),
    active boolean DEFAULT true NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone,
    timezone character varying(64),
    allowed_windows jsonb,
    version bigint NOT NULL,
    snapshot_fingerprint character varying(64) NOT NULL,
    deleted_at timestamp with time zone,
    CONSTRAINT ck_recipients_allowed_windows_not_json_null CHECK ((jsonb_typeof(allowed_windows) <> 'null'::text)),
    CONSTRAINT ck_recipients_email_not_blank CHECK (((email IS NULL) OR (btrim((email)::text) <> ''::text))),
    CONSTRAINT ck_recipients_locale_not_blank CHECK (((locale IS NULL) OR (btrim((locale)::text) <> ''::text))),
    CONSTRAINT ck_recipients_telegram_id_not_zero CHECK (((telegram_id IS NULL) OR (telegram_id <> 0))),
    CONSTRAINT ck_recipients_timezone_not_blank CHECK (((timezone IS NULL) OR (btrim((timezone)::text) <> ''::text))),
    CONSTRAINT ck_recipients_tombstone CHECK (((deleted_at IS NULL) OR ((telegram_id IS NULL) AND (email IS NULL) AND (locale IS NULL) AND (timezone IS NULL) AND (allowed_windows IS NULL) AND (active = false)))),
    CONSTRAINT ck_recipients_version_not_negative CHECK ((version >= 0))
)""",
    r"""CREATE TABLE public.section_members (
    section_id uuid NOT NULL,
    operator_id uuid NOT NULL
)""",
    r"""CREATE TABLE public.sections (
    id uuid NOT NULL,
    key character varying(100) NOT NULL,
    label character varying(200) NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    roster_declared boolean DEFAULT false NOT NULL
)""",
    r"""CREATE TABLE public.thread_read_states (
    thread_id uuid NOT NULL,
    participant uuid NOT NULL,
    last_read_at timestamp with time zone NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
)""",
    r"""CREATE TABLE public.threads (
    id uuid NOT NULL,
    client uuid NOT NULL,
    operator_kind character varying(20) NOT NULL,
    operator_value uuid NOT NULL,
    assignee uuid,
    assigned_at timestamp with time zone,
    kind character varying(20) NOT NULL,
    subject_type character varying(100),
    subject_id character varying(200),
    title character varying(500),
    priority integer,
    status character varying(20) DEFAULT 'open'::character varying NOT NULL,
    last_message_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone,
    close_notify_pending_at timestamp with time zone,
    idempotency_key character varying(200) NOT NULL,
    fingerprint character varying(64) NOT NULL,
    revision integer DEFAULT 1 NOT NULL,
    CONSTRAINT ck_threads_revision_positive CHECK ((revision >= 1)),
    CONSTRAINT ck_threads_subject_ref_both_or_neither CHECK (((subject_type IS NULL) = (subject_id IS NULL)))
)""",
    r"""ALTER TABLE ONLY public.address_letters
    ADD CONSTRAINT address_letters_pkey PRIMARY KEY (notification_id)""",
    r"""ALTER TABLE ONLY public.category_mutes
    ADD CONSTRAINT category_mutes_pkey PRIMARY KEY (recipient_id, category)""",
    r"""ALTER TABLE ONLY public.channel_opt_outs
    ADD CONSTRAINT channel_opt_outs_pkey PRIMARY KEY (recipient_id, channel)""",
    r"""ALTER TABLE ONLY public.email_contents
    ADD CONSTRAINT email_contents_pkey PRIMARY KEY (notification_id)""",
    r"""ALTER TABLE ONLY public.first_with_address_jobs
    ADD CONSTRAINT first_with_address_jobs_pkey PRIMARY KEY (notification_id)""",
    r"""ALTER TABLE ONLY public.group_memberships
    ADD CONSTRAINT group_memberships_pkey PRIMARY KEY (group_key, recipient_id)""",
    r"""ALTER TABLE ONLY public.in_app_texts
    ADD CONSTRAINT in_app_texts_pkey PRIMARY KEY (delivery_id)""",
    r"""ALTER TABLE ONLY public.intake_outcomes
    ADD CONSTRAINT intake_outcomes_pkey PRIMARY KEY (id)""",
    r"""ALTER TABLE ONLY public.llm_answers
    ADD CONSTRAINT llm_answers_pkey PRIMARY KEY (notification_id)""",
    r"""ALTER TABLE ONLY public.llm_calls
    ADD CONSTRAINT llm_calls_pkey PRIMARY KEY (notification_id)""",
    r"""ALTER TABLE ONLY public.login_attempts
    ADD CONSTRAINT login_attempts_pkey PRIMARY KEY (state_hash)""",
    r"""ALTER TABLE ONLY public.login_codes
    ADD CONSTRAINT login_codes_pkey PRIMARY KEY (attempt_hash)""",
    r"""ALTER TABLE ONLY public.login_letters
    ADD CONSTRAINT login_letters_pkey PRIMARY KEY (notification_id)""",
    r"""ALTER TABLE ONLY public.message_variant_requests
    ADD CONSTRAINT message_variant_requests_pkey PRIMARY KEY (id)""",
    r"""ALTER TABLE ONLY public.message_variants
    ADD CONSTRAINT message_variants_pkey PRIMARY KEY (id)""",
    r"""ALTER TABLE ONLY public.messages
    ADD CONSTRAINT messages_pkey PRIMARY KEY (id)""",
    r"""ALTER TABLE ONLY public.notification_deliveries
    ADD CONSTRAINT notification_deliveries_pkey PRIMARY KEY (id)""",
    r"""ALTER TABLE ONLY public.notification_transitions
    ADD CONSTRAINT notification_transitions_pkey PRIMARY KEY (id)""",
    r"""ALTER TABLE ONLY public.notifications
    ADD CONSTRAINT notifications_pkey PRIMARY KEY (id)""",
    r"""ALTER TABLE ONLY public.push_outbox
    ADD CONSTRAINT push_outbox_pkey PRIMARY KEY (id)""",
    r"""ALTER TABLE ONLY public.recipients
    ADD CONSTRAINT recipients_pkey PRIMARY KEY (id)""",
    r"""ALTER TABLE ONLY public.section_members
    ADD CONSTRAINT section_members_pkey PRIMARY KEY (section_id, operator_id)""",
    r"""ALTER TABLE ONLY public.sections
    ADD CONSTRAINT sections_pkey PRIMARY KEY (id)""",
    r"""ALTER TABLE ONLY public.thread_read_states
    ADD CONSTRAINT thread_read_states_pkey PRIMARY KEY (thread_id, participant)""",
    r"""ALTER TABLE ONLY public.threads
    ADD CONSTRAINT threads_pkey PRIMARY KEY (id)""",
    r"""CREATE INDEX ix_deliveries_inbox_keyset ON public.notification_deliveries USING btree (recipient_id, channel, sent_at DESC, id DESC) WHERE ((status)::text = 'sent'::text)""",
    r"""CREATE INDEX ix_group_memberships_recipient_id ON public.group_memberships USING btree (recipient_id)""",
    r"""CREATE INDEX ix_llm_answers_keep ON public.llm_answers USING btree (keep_until) WHERE (body IS NOT NULL)""",
    r"""CREATE INDEX ix_login_attempts_created_at ON public.login_attempts USING btree (created_at)""",
    r"""CREATE INDEX ix_login_codes_address_window ON public.login_codes USING btree (address_key, created_at)""",
    r"""CREATE INDEX ix_login_codes_created_at ON public.login_codes USING btree (created_at)""",
    r"""CREATE INDEX ix_login_codes_ip_window ON public.login_codes USING btree (ip_key, created_at) WHERE (ip_key IS NOT NULL)""",
    r"""CREATE INDEX ix_login_codes_link_window ON public.login_codes USING btree (link_key_hash, created_at) WHERE (link_key_hash IS NOT NULL)""",
    r"""CREATE INDEX ix_messages_sender ON public.messages USING btree (sender)""",
    r"""CREATE INDEX ix_messages_thread_created ON public.messages USING btree (thread_id, created_at)""",
    r"""CREATE INDEX ix_notification_deliveries_notification_id ON public.notification_deliveries USING btree (notification_id)""",
    r"""CREATE INDEX ix_notification_deliveries_recipient_id ON public.notification_deliveries USING btree (recipient_id)""",
    r"""CREATE INDEX ix_notification_deliveries_status ON public.notification_deliveries USING btree (status, notification_id, id)""",
    r"""CREATE INDEX ix_notification_deliveries_unread ON public.notification_deliveries USING btree (recipient_id, channel) WHERE (((status)::text = 'sent'::text) AND (read_at IS NULL))""",
    r"""CREATE INDEX ix_notifications_correlation ON public.notifications USING btree (correlation) WHERE (correlation IS NOT NULL)""",
    r"""CREATE INDEX ix_notifications_expired_deletable ON public.notifications USING btree (expiry_at) WHERE ((expiry_at IS NOT NULL) AND (status IN ('sent', 'partial_sent', 'expired', 'cancelled', 'suppressed', 'no_recipients')))""",
    r"""CREATE INDEX ix_notifications_lane_status_scheduled ON public.notifications USING btree (lane, status, scheduled_at)""",
    r"""CREATE INDEX ix_notifications_status ON public.notifications USING btree (status)""",
    r"""CREATE INDEX ix_notifications_type ON public.notifications USING btree (type)""",
    r"""CREATE INDEX ix_push_outbox_notification ON public.push_outbox USING btree (notification_id)""",
    r"""CREATE INDEX ix_recipients_active ON public.recipients USING btree (active)""",
    r"""CREATE INDEX ix_recipients_book ON public.recipients USING btree (created_at, id)""",
    r"""CREATE INDEX ix_recipients_telegram_id ON public.recipients USING btree (telegram_id)""",
    r"""CREATE INDEX ix_section_members_operator_id ON public.section_members USING btree (operator_id)""",
    r"""CREATE INDEX ix_thread_read_states_participant ON public.thread_read_states USING btree (participant)""",
    r"""CREATE INDEX ix_threads_activity ON public.threads USING btree (COALESCE(last_message_at, created_at) DESC, id DESC)""",
    r"""CREATE INDEX ix_threads_assignee ON public.threads USING btree (assignee)""",
    r"""CREATE INDEX ix_threads_client ON public.threads USING btree (client)""",
    r"""CREATE INDEX ix_threads_client_activity ON public.threads USING btree (client, COALESCE(last_message_at, created_at) DESC, id DESC)""",
    r"""CREATE INDEX ix_threads_close_notify_pending ON public.threads USING btree (close_notify_pending_at) WHERE (close_notify_pending_at IS NOT NULL)""",
    r"""CREATE INDEX ix_threads_operator_user ON public.threads USING btree (operator_value) WHERE ((operator_kind)::text = 'user'::text)""",
    r"""CREATE INDEX ix_transitions_changes ON public.notification_transitions USING btree (xact_id, id) INCLUDE (notification_id)""",
    r"""CREATE INDEX ix_transitions_channel_window ON public.notification_transitions USING btree (at) INCLUDE (channel, outcome, failure_class) WHERE ((subject)::text = 'channel'::text)""",
    r"""CREATE INDEX ix_transitions_forgetting ON public.notification_transitions USING btree (recipient_id) WHERE (provider_text IS NOT NULL)""",
    r"""CREATE INDEX ix_transitions_path ON public.notification_transitions USING btree (notification_id, id)""",
    r"""CREATE UNIQUE INDEX uq_intake_outcomes_key_fingerprint_outcome ON public.intake_outcomes USING btree (idempotency_key, fingerprint, outcome)""",
    r"""CREATE UNIQUE INDEX uq_message_variant_requests_idempotency_key ON public.message_variant_requests USING btree (idempotency_key)""",
    r"""CREATE UNIQUE INDEX uq_message_variant_requests_job ON public.message_variant_requests USING btree (message_id, locale, job_id)""",
    r"""CREATE UNIQUE INDEX uq_message_variants_idempotency_key ON public.message_variants USING btree (idempotency_key)""",
    r"""CREATE UNIQUE INDEX uq_message_variants_message_locale ON public.message_variants USING btree (message_id, locale)""",
    r"""CREATE UNIQUE INDEX uq_messages_idempotency_key ON public.messages USING btree (idempotency_key)""",
    r"""CREATE UNIQUE INDEX uq_notifications_idempotency_key ON public.notifications USING btree (idempotency_key)""",
    r"""CREATE UNIQUE INDEX uq_sections_key ON public.sections USING btree (key)""",
    r"""CREATE UNIQUE INDEX uq_threads_dedup_dm ON public.threads USING btree (client, operator_kind, operator_value) WHERE (((kind)::text = 'dm'::text) AND (subject_type IS NULL))""",
    r"""CREATE UNIQUE INDEX uq_threads_dedup_subject ON public.threads USING btree (client, operator_kind, operator_value, subject_type, subject_id) WHERE (subject_type IS NOT NULL)""",
    r"""CREATE UNIQUE INDEX uq_threads_idempotency_key ON public.threads USING btree (idempotency_key)""",
    r"""CREATE TRIGGER threads_revision BEFORE UPDATE ON public.threads FOR EACH ROW EXECUTE FUNCTION public.threads_revision_next()""",
    r"""ALTER TABLE ONLY public.address_letters
    ADD CONSTRAINT address_letters_notification_id_fkey FOREIGN KEY (notification_id) REFERENCES public.notifications(id) ON DELETE CASCADE""",
    r"""ALTER TABLE ONLY public.category_mutes
    ADD CONSTRAINT category_mutes_recipient_id_fkey FOREIGN KEY (recipient_id) REFERENCES public.recipients(id) ON DELETE CASCADE""",
    r"""ALTER TABLE ONLY public.channel_opt_outs
    ADD CONSTRAINT channel_opt_outs_recipient_id_fkey FOREIGN KEY (recipient_id) REFERENCES public.recipients(id) ON DELETE CASCADE""",
    r"""ALTER TABLE ONLY public.email_contents
    ADD CONSTRAINT email_contents_notification_id_fkey FOREIGN KEY (notification_id) REFERENCES public.notifications(id) ON DELETE CASCADE""",
    r"""ALTER TABLE ONLY public.first_with_address_jobs
    ADD CONSTRAINT first_with_address_jobs_notification_id_fkey FOREIGN KEY (notification_id) REFERENCES public.notifications(id) ON DELETE CASCADE""",
    r"""ALTER TABLE ONLY public.group_memberships
    ADD CONSTRAINT group_memberships_recipient_id_fkey FOREIGN KEY (recipient_id) REFERENCES public.recipients(id) ON DELETE CASCADE""",
    r"""ALTER TABLE ONLY public.in_app_texts
    ADD CONSTRAINT in_app_texts_delivery_id_fkey FOREIGN KEY (delivery_id) REFERENCES public.notification_deliveries(id) ON DELETE CASCADE""",
    r"""ALTER TABLE ONLY public.intake_outcomes
    ADD CONSTRAINT intake_outcomes_notification_id_fkey FOREIGN KEY (notification_id) REFERENCES public.notifications(id) ON DELETE SET NULL""",
    r"""ALTER TABLE ONLY public.llm_answers
    ADD CONSTRAINT llm_answers_notification_id_fkey FOREIGN KEY (notification_id) REFERENCES public.notifications(id) ON DELETE CASCADE""",
    r"""ALTER TABLE ONLY public.llm_calls
    ADD CONSTRAINT llm_calls_notification_id_fkey FOREIGN KEY (notification_id) REFERENCES public.notifications(id) ON DELETE CASCADE""",
    r"""ALTER TABLE ONLY public.login_letters
    ADD CONSTRAINT login_letters_notification_id_fkey FOREIGN KEY (notification_id) REFERENCES public.notifications(id) ON DELETE CASCADE""",
    r"""ALTER TABLE ONLY public.message_variant_requests
    ADD CONSTRAINT message_variant_requests_message_id_fkey FOREIGN KEY (message_id) REFERENCES public.messages(id) ON DELETE CASCADE""",
    r"""ALTER TABLE ONLY public.message_variants
    ADD CONSTRAINT message_variants_message_id_fkey FOREIGN KEY (message_id) REFERENCES public.messages(id) ON DELETE CASCADE""",
    r"""ALTER TABLE ONLY public.messages
    ADD CONSTRAINT messages_sender_fkey FOREIGN KEY (sender) REFERENCES public.recipients(id) ON DELETE RESTRICT""",
    r"""ALTER TABLE ONLY public.messages
    ADD CONSTRAINT messages_thread_id_fkey FOREIGN KEY (thread_id) REFERENCES public.threads(id) ON DELETE CASCADE""",
    r"""ALTER TABLE ONLY public.notification_deliveries
    ADD CONSTRAINT notification_deliveries_notification_id_fkey FOREIGN KEY (notification_id) REFERENCES public.notifications(id) ON DELETE CASCADE""",
    r"""ALTER TABLE ONLY public.notification_deliveries
    ADD CONSTRAINT notification_deliveries_recipient_id_fkey FOREIGN KEY (recipient_id) REFERENCES public.recipients(id) ON DELETE CASCADE""",
    r"""ALTER TABLE ONLY public.notification_transitions
    ADD CONSTRAINT notification_transitions_notification_id_fkey FOREIGN KEY (notification_id) REFERENCES public.notifications(id) ON DELETE CASCADE""",
    r"""ALTER TABLE ONLY public.push_outbox
    ADD CONSTRAINT push_outbox_notification_id_fkey FOREIGN KEY (notification_id) REFERENCES public.notifications(id) ON DELETE CASCADE""",
    r"""ALTER TABLE ONLY public.section_members
    ADD CONSTRAINT section_members_operator_id_fkey FOREIGN KEY (operator_id) REFERENCES public.recipients(id) ON DELETE CASCADE""",
    r"""ALTER TABLE ONLY public.section_members
    ADD CONSTRAINT section_members_section_id_fkey FOREIGN KEY (section_id) REFERENCES public.sections(id) ON DELETE CASCADE""",
    r"""ALTER TABLE ONLY public.thread_read_states
    ADD CONSTRAINT thread_read_states_participant_fkey FOREIGN KEY (participant) REFERENCES public.recipients(id) ON DELETE RESTRICT""",
    r"""ALTER TABLE ONLY public.thread_read_states
    ADD CONSTRAINT thread_read_states_thread_id_fkey FOREIGN KEY (thread_id) REFERENCES public.threads(id) ON DELETE CASCADE""",
    r"""ALTER TABLE ONLY public.threads
    ADD CONSTRAINT threads_assignee_fkey FOREIGN KEY (assignee) REFERENCES public.recipients(id) ON DELETE RESTRICT""",
    r"""ALTER TABLE ONLY public.threads
    ADD CONSTRAINT threads_client_fkey FOREIGN KEY (client) REFERENCES public.recipients(id) ON DELETE RESTRICT""",
)


def upgrade() -> None:
    for statement in _SCHEMA:
        op.execute(statement)
