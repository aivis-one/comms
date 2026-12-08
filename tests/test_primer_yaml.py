"""primer.yaml against comms' code (W2-2).

`env` holds exactly the values of an instance that comms reads -- held
both ways here, against the code's own registries: the settings
(app/core/config.py Settings), the channels (app/core/channels.py) and
the `comms` command (app/cli.py). What the machine's loader says of the
file is asked of the machine itself, in CI's job `machine`
(scripts/check_primer_yaml.py): the machine is not in comms' locks.

And the contract: the seams comms gives the product, `provides`, and the
one it takes, `requires` (W4-2), are the ones deploy/INTEGRATION.md
section 15 describes -- both ways.

And the hand-over (W1-2): with no env_file, a value reaches a comms
process only through `environment:` of deploy/docker-compose.yml -- so
every key of `env` that is a setting is passed to every process built
from the image, and the two values compose builds (COMPOSED) are built
from their keys. The machine checks that every reference is a key of
`env`; it does not check that a key is referenced at all.
"""

import re
from pathlib import Path
from typing import Any

import pytest
import yaml

from app import cli
from app.core.channels import CHANNEL_SPECS
from app.core.config import AUTH_PROCESS, PROCESS_KEYS, SHARED_PROCESS, Settings
from app.core.modules import MODULE_SPECS

_REPO = Path(__file__).resolve().parents[1]
_PRIMER: dict[str, Any] = yaml.safe_load(
    (_REPO / "primer.yaml").read_text(encoding="utf-8"),
)
_ENV: dict[str, dict[str, Any]] = _PRIMER["env"]
_PROVIDES: list[str] = _PRIMER["provides"]
_REQUIRES: list[str] = _PRIMER["requires"]
_ACCEPTS: dict[str, dict[str, Any]] = _PRIMER["accepts"]
# The variable of each kind of data comms takes: the machine's, never a
# key of `env` (S.accepts-env, W4-1).
_ACCEPTED_ENV: set[str] = {kind["env"] for kind in _ACCEPTS.values()}
# The values the `comms` command derives (TestDerived).
_DERIVED: dict[str, dict[str, Any]] = {
    key: source for key, source in _ENV.items() if source["source"] == "derived"
}

# Every setting by its variable, with its default in code.
_DEFAULTS: dict[str, Any] = {
    name.upper(): field.default for name, field in Settings.model_fields.items()
}

# A setting whose default is None or "" has no value of its own: the
# instance must give it, or it switches something off. Each one is a key
# of `env`, or here -- with the reason it is not.
NOT_IN_ENV: dict[str, str] = {
    "DATABASE_URL": "built by compose from POSTGRES_PASSWORD (W1-2)",
    "REDIS_URL": "built by compose from COMMS_EVENTS_PASSWORD (W1-2)",
    "TEMPLATES_OVERLAY_DIR": (
        "the machine has no kind of data for the overlay: empty, no overlay"
    ),
    "COMMS_SERVICE_TOKEN_NEXT": (
        "the machine has no change of key yet (Primer's letter of 12.11)"
    ),
    "COMMS_WORKER_LANES": "unset is every lane: a default, not an absence",
}

# The two values comms reads that compose builds from keys of `env`: the
# key each is built from (tests/test_primer_yaml.py TestTheHandOver).
COMPOSED: dict[str, str] = {
    "DATABASE_URL": "POSTGRES_PASSWORD",
    "REDIS_URL": "COMMS_EVENTS_PASSWORD",
}

# A setting with a default in code is the product's constant and not a key
# of `env` (contract 3 rule 1) -- but for these, a fact of the instance.
DEFAULTED_IN_ENV: dict[str, str] = {
    "EMAIL_MAILGUN_REGION": (
        "the region of the instance's provider account: a deploy on the "
        "other region has no other way to say so (gate W2-2)"
    ),
}


def _unset_default(value: Any) -> bool:
    return value is None or value == ""


class TestEnvIsWhatCommsReads:
    def test_every_key_is_read_or_given(self) -> None:
        """A key of `env` is a setting, a variable of the `comms` command,
        a seam comms gives, or what compose builds a setting from."""
        known = (
            set(_DEFAULTS) | set(cli.READS) | set(_PROVIDES) | set(COMPOSED.values())
        )
        assert _ENV  # the pair: there are keys to read
        assert sorted(set(_ENV) - known) == []

    def test_no_key_is_a_setting_with_a_default(self) -> None:
        defaulted = {
            key for key in _ENV
            if key in _DEFAULTS and not _unset_default(_DEFAULTS[key])
        }
        assert defaulted == set(DEFAULTED_IN_ENV)
        # The pair: the rule sees defaults -- it found the one key of `env`
        # with a default (above, not empty), and it sees the defaults of
        # settings that are no key of `env`, named here. Was a share, "most
        # settings have one" (until LEG-1 a count, `> 30`, which taking
        # app_env out broke): right while they were most; O-1 added the
        # four settings of `oauth`, none with a default, and made it half
        # (30 of 60) -- the pair never meant "most", only "seen".
        assert DEFAULTED_IN_ENV
        seen = {key for key, value in _DEFAULTS.items() if not _unset_default(value)}
        assert {"LOG_LEVEL", "NOTIFICATION_POLL_INTERVAL_SECONDS",
                "DEFAULT_TIMEZONE"} <= seen - set(_ENV)

    def test_every_value_comms_needs_is_in_env_or_said_why(self) -> None:
        needed = {key for key, value in _DEFAULTS.items() if _unset_default(value)}
        assert "TELEGRAM_ENABLED" in needed  # the pair: the flags are among them
        assert sorted(
            needed - set(_ENV) - set(NOT_IN_ENV) - _ACCEPTED_ENV,
        ) == []

    def test_the_exceptions_are_still_exceptions(self) -> None:
        """A row of NOT_IN_ENV is a setting with no default of its own and
        not a key of `env`; one that is no longer either is gone from here."""
        for key in NOT_IN_ENV:
            assert key in _DEFAULTS and _unset_default(_DEFAULTS[key]), key
            assert key not in _ENV, key
        for key in DEFAULTED_IN_ENV:
            assert key in _DEFAULTS and not _unset_default(_DEFAULTS[key]), key

    def test_what_compose_builds_from_is_minted(self) -> None:
        for setting, key in COMPOSED.items():
            assert setting in NOT_IN_ENV
            assert _ENV[key] == {"source": "minted"}, key


_CHANNELS = [spec for spec in CHANNEL_SPECS if spec.flag is not None]
# Every option of the instance: a channel with a flag, or a module (L-1,
# app/core/modules.py) -- switched alike, by its flag from the passport,
# its keys under `when: <option>`.
_OPTIONS: list[Any] = [*_CHANNELS, *MODULE_SPECS]


def _option_keys(spec: Any) -> list[str]:
    """The keys of an option: a channel's declared and defaulted ones, a
    module's own."""
    return [*spec.keys, *getattr(spec, "optional_validators", {})]


class TestTheProfileIsData:
    """W4-1: the profile comes as data comms takes (form D of protocol
    4.5): `accepts.profile`, checked by `comms validate --profile <dir>`
    and given under TEMPLATES_DIR, the setting comms reads -- never a key
    of `env`, which the machine refuses (S.accepts-env). Mutations: the
    kind removed, TEMPLATES_DIR back in `env` or among NOT_IN_ENV."""

    def test_the_profile_is_accepted_under_the_setting_comms_reads(self) -> None:
        """Was {"profile"} alone: D added the set of texts (the contract's
        form 4.4, part D), given under TEMPLATES_TEXTS_DIR -- each kind
        under the setting comms reads, empty by default."""
        assert set(_ACCEPTS) == {"profile", "texts"}
        assert _ACCEPTS["profile"]["env"] == "TEMPLATES_DIR"
        assert "templates_dir" in Settings.model_fields
        assert _unset_default(_DEFAULTS["TEMPLATES_DIR"])
        assert _ACCEPTS["texts"]["env"] == "TEMPLATES_TEXTS_DIR"
        assert "templates_texts_dir" in Settings.model_fields
        assert _unset_default(_DEFAULTS["TEMPLATES_TEXTS_DIR"])

    def test_every_process_takes_the_profile(self) -> None:
        """W7-1: each process of the image reads the profile at its start
        (install_profile_from_settings) and is named by `services` -- the
        processes of deploy/docker-compose.yml, four. Without the field the
        machine binds it on `app` alone and the others refuse to start. Was
        "every process but those of READS_NO_PROFILE" -- comms-auth, which
        read none -- until O-6 made it draw its pages from the profile's
        texts (app/auth.py); before O-1 "every process of the image,
        three". Mutations: the field removed, a process left out
        (comms-auth among them, Mq15), a name compose does not have."""
        readers = sorted(_PROCESSES)
        assert readers == [
            "comms-app", "comms-auth", "comms-consumer", "comms-worker",
        ]
        for kind in ("profile", "texts"):  # D: the set is read where the profile is
            services = _ACCEPTS[kind]["services"]
            assert sorted(services) == readers, kind
            assert len(services) == len(set(services)), kind

    def test_the_path_is_not_a_key_of_env(self) -> None:
        assert _ACCEPTED_ENV  # the pair: there is a variable to keep out
        assert _ACCEPTED_ENV.isdisjoint(_ENV)
        assert _ACCEPTED_ENV.isdisjoint(NOT_IN_ENV)

    def test_the_validator_is_the_comms_command(self) -> None:
        """The command the machine runs, <dir> its copy's path, is the
        `comms` command of the image (bin/comms -> app/cli.py main), and
        its parser takes it as written."""
        words = _ACCEPTS["profile"]["validate"].split()
        assert words[:2] == ["comms", "validate"]
        assert "<dir>" in words
        parsed = cli._parser().parse_args(
            [w.replace("<dir>", "/primer/data/profile") for w in words[1:]],
        )
        assert (parsed.command, parsed.profile) == ("validate", "/primer/data/profile")
        # D: the set's command alike -- the set alone, no profile.
        words = _ACCEPTS["texts"]["validate"].split()
        assert words[:2] == ["comms", "validate"] and "<dir>" in words
        parsed = cli._parser().parse_args(
            [w.replace("<dir>", "/primer/data/texts") for w in words[1:]],
        )
        assert (parsed.command, parsed.profile, parsed.texts) == (
            "validate", None, "/primer/data/texts",
        )

    def test_the_languages_come_from_the_passport(self) -> None:
        """W4-1: comms has no languages of its own (protocol 5.2.2)."""
        assert _ENV["LANGUAGES"] == {"source": "passport", "key": "languages"}
        assert _ENV["DEFAULT_LANGUAGE"] == {
            "source": "passport", "key": "default_language",
        }


class TestChannels:
    def test_the_options_are_the_switchable_channels_and_the_modules(
        self,
    ) -> None:
        """Was test_the_options_are_the_switchable_channels: every option
        was a channel. L-1 added an option that is no channel, `login`, a
        module of app/core/modules.py -- the options are now both
        registries together, each name once, so a misspelt option is
        still red. Mutation 1.3: `login` out of `options`."""
        assert _CHANNELS and MODULE_SPECS  # the pair
        names = [spec.name for spec in _OPTIONS]
        assert len(names) == len(set(names))
        assert sorted(_PRIMER["options"]) == sorted(names)

    @pytest.mark.parametrize("spec", _OPTIONS, ids=lambda spec: spec.name)
    def test_the_flag_comes_from_the_passport(self, spec: Any) -> None:
        assert _ENV[spec.flag] == {"source": "passport", "key": f"options.{spec.name}"}

    @pytest.mark.parametrize("spec", _OPTIONS, ids=lambda spec: spec.name)
    def test_every_key_of_the_channel_is_under_its_option(self, spec: Any) -> None:
        """A module's keys too, since L-1. Mutation 1.1: the secret of
        `login` without `when: login`."""
        keys = _option_keys(spec)
        assert keys  # the pair: the option has keys
        for key in keys:
            if key in _ENV:
                assert _ENV[key].get("when") == spec.name, key
        assert [key for key in spec.keys if key not in _ENV] == []

    def test_the_commands_variables_are_telegrams(self) -> None:
        for key in cli.READS:
            assert _ENV[key].get("when") == "telegram", key

    def test_every_key_under_an_option_is_its_channels(self) -> None:
        """The other way: a key under `when: <option>` is a key of that
        channel or module, a variable of the command that derives for a
        channel, a seam comms takes from the product (`requires`) -- the
        third since S-1, the product's storage under `when: llm` (the
        machine's DM-122): not a key of the channel, which is live without
        it; its option is held by TestTheContract -- or a value the
        command derives (O-1c: TELEGRAM_BOT_ID, no key comms reads), its
        option held by TestDerived. The pair: a module's key, the seam and
        the derived id are among them (L-1, S-1, O-1c)."""
        under = {key for key, source in _ENV.items() if source.get("when")}
        assert "TELEGRAM_LOGIN_CLIENT_SECRET" in under
        assert "PRODUCT_STORAGE_ADDRESS" in under
        assert "TELEGRAM_BOT_ID" in under
        for key in sorted(under):
            when = _ENV[key]["when"]
            (spec,) = [spec for spec in _OPTIONS if spec.name == when]
            assert key in (
                *_option_keys(spec), *cli.READS, *_REQUIRES, *_DERIVED,
            ), key


# The keys of a derived value: the machine's `Derived` (pridem 0.1.21),
# `secret` its one optional field -- a secret without it.
_DERIVED_FIELDS = {"source", "run", "when", "secret"}
# The derived values that are no secret, and why: each one's `secret: false`
# drops the machine's bound of 16 characters and its scrubbing.
NOT_SECRET: dict[str, str] = {
    "TELEGRAM_BOT_ID": "the bot's public id, 9-10 digits (O-1c, the machine 0.1.21)",
}


class TestDerived:
    def test_every_derived_value_has_its_command(self) -> None:
        """Was the bot's URL alone: O-1c added the bot's id."""
        assert _DERIVED == {
            "TELEGRAM_BOT_URL": {
                "source": "derived", "run": "comms derive bot-url", "when": "telegram",
            },
            "TELEGRAM_BOT_ID": {
                "source": "derived", "run": "comms derive bot-id",
                "secret": False, "when": "telegram",
            },
        }
        for source in _DERIVED.values():
            program, verb, name = source["run"].split()
            assert (program, verb) == ("comms", "derive")
            assert name in cli._VALUES

    def test_every_derived_value_is_telegrams(self) -> None:
        """The command derives from the bot's token and the link host
        alone (cli.READS, test_the_commands_variables_are_telegrams): a
        derived value lives under that option -- off, the machine runs no
        command that would find no token."""
        assert _DERIVED  # the pair
        assert {k: v.get("when") for k, v in _DERIVED.items()} == dict.fromkeys(
            _DERIVED, "telegram",
        )

    def test_secret_is_said_only_of_what_is_no_secret(self) -> None:
        """O-1c: a derived value is a secret unless it says `secret:
        false`, and says it only when it is one of NOT_SECRET -- a bool,
        never a word the loader would read otherwise; no field the
        machine's Derived lacks. The pair: one says it, one does not."""
        for key, source in _DERIVED.items():
            assert set(source) <= _DERIVED_FIELDS, key
            if key in NOT_SECRET:
                assert source["secret"] is False, key
            else:
                assert "secret" not in source, key
        assert set(NOT_SECRET) < set(_DERIVED)

    def test_the_bot_id_is_given_to_the_product(self) -> None:
        """Was test_the_bot_id_waits_for_the_machine: the machine refused
        a derived value shorter than 16 characters until 0.1.21 took
        `secret: false` (O-1c). Now the key is in `env`, its command
        exists, and it is a seam comms gives -- the last of `provides`.
        comms itself does not read it: no setting
        (test_nothing_else_of_env_is_passed keeps it out of compose)."""
        assert "bot-id" in cli._VALUES
        assert "TELEGRAM_BOT_ID" in _ENV
        assert _PROVIDES[-1] == "TELEGRAM_BOT_ID"
        assert "TELEGRAM_BOT_ID" not in _DEFAULTS


# ---------------------------------------------------------------------------
# the contract: deploy/INTEGRATION.md section 15
# ---------------------------------------------------------------------------

_DOC = (_REPO / "deploy" / "INTEGRATION.md").read_text(encoding="utf-8")


def _section(number: str) -> str:
    start = _DOC.index(f"\n## {number}. ")
    end = _DOC.find("\n## ", start + 1)
    return _DOC[start:end]


def _block(section: str, lead: str) -> str:
    """The paragraph of `section` that opens with `lead`, through the
    table after it: up to the next paragraph in bold."""
    start = section.index(lead)
    end = section.find("\n**", start + len(lead))
    return section[start:] if end < 0 else section[start:end]


def _seam_rows(text: str) -> list[str]:
    """The first column of the seams table: | `NAME` | what it is |."""
    return re.findall(r"^\| `([A-Z][A-Z0-9_]*)` \|", text, flags=re.M)


_GIVES = "**The seams: what comms gives the product.**"
# Was "**The seam comms takes from the product.**": one seam until O-1.
_TAKES = "**The seams comms takes from the product.**"


class TestTheContract:
    def test_the_seams_described_are_the_seams_given(self) -> None:
        """Was read off the whole section; since W4-2 the section has a
        second table, of the seam comms takes, so each table is read
        under its own paragraph."""
        rows = _seam_rows(_block(_section("15"), _GIVES))
        assert rows  # the pair: the table is read
        assert len(rows) == len(set(rows))
        assert sorted(rows) == sorted(_PROVIDES)

    def test_the_seam_described_is_the_seam_taken(self) -> None:
        """Was the storage alone; O-1 added the two seams of the door of
        the AI clients."""
        rows = _seam_rows(_block(_section("15"), _TAKES))
        assert rows == _REQUIRES == [
            "PRODUCT_STORAGE_ADDRESS", "OAUTH_ISSUER", "OAUTH_RESOURCE_URL",
        ]

    def test_the_seam_taken_is_a_seam_from_the_product(self) -> None:
        """W4-2, both ways: every name of `requires` is a key of `env` from
        the product, and every such key of `env` is in `requires`. Held
        the seam under no option until S-1, when the machine checked
        `requires` whatever the options; its option is now
        test_the_seam_is_under_the_option_that_reads_it."""
        storage = _ENV["PRODUCT_STORAGE_ADDRESS"]
        assert (storage["source"], storage["from"]) == ("seam", "product")
        seams = sorted(key for key, value in _ENV.items() if value["source"] == "seam")
        assert seams == sorted(_REQUIRES)

    def test_the_seam_is_under_the_option_that_reads_it(self) -> None:
        """S-1 (the machine's DM-122): the product's storage is read by the
        llm channel alone (app/core/config.py), so it is under `when: llm`
        -- with the option off the machine requires nothing of the
        product -- and section 15 says so in its row, with the option the
        file names. The pair: the row is read."""
        assert _ENV["PRODUCT_STORAGE_ADDRESS"] == {
            "source": "seam", "from": "product", "when": "llm",
        }
        block = _block(_section("15"), _TAKES)
        (row,) = [
            line for line in block.splitlines()
            if line.startswith("| `PRODUCT_STORAGE_ADDRESS` |")
        ]
        assert f"Under `when: {_ENV['PRODUCT_STORAGE_ADDRESS']['when']}`" in row

    def test_every_seam_is_a_key_of_env(self) -> None:
        assert _PROVIDES
        assert [name for name in _PROVIDES if name not in _ENV] == []

    def test_the_bot_token_is_a_seam_for_the_transition(self) -> None:
        """W2-3: the token is given for the product's Mini App sign-in until
        Telegram's public key; the row says so and points at the marker,
        which stands at the name in primer.yaml (one full copy)."""
        (row,) = [
            line for line in _section("15").splitlines()
            if line.startswith("| `TELEGRAM_BOT_TOKEN` |")
        ]
        assert "public key" in row
        assert "the seam is removed" in row
        assert "KNOWN CEILING at this name in `primer.yaml`" in row
        raw = (_REPO / "primer.yaml").read_text(encoding="utf-8")
        marker = raw.index("# KNOWN CEILING (acknowledged by design -- the bot's")
        name = raw.index("  - TELEGRAM_BOT_TOKEN\n")
        assert raw.index("provides:") < marker < name
        assert raw.count("KNOWN CEILING") == 1

    def test_the_reader_sees_the_machine_it_needs(self) -> None:
        """Was test_the_reader_sees_why_the_bot_id_waits: O-1c gave the
        key back with `secret: false`, which the machine takes from 0.1.21
        on -- the section names it, and the wait is gone."""
        section = _section("15")
        assert "0.1.21 or newer" in section
        assert "`TELEGRAM_BOT_ID` is a derived value with `secret: false`" in section
        assert "waits for the machine" not in section

    def test_the_rows_reader_sees_every_form(self) -> None:
        text = "| `A_B` | x |\n|---|---|\n| `C` | y |\n| not `D` | z |\n"
        assert _seam_rows(text) == ["A_B", "C"]


# ---------------------------------------------------------------------------
# the hand-over: deploy/docker-compose.yml passes what `env` gives (W1-2)
# ---------------------------------------------------------------------------

_COMPOSE: dict[str, Any] = yaml.safe_load(
    (_REPO / "deploy" / "docker-compose.yml").read_text(encoding="utf-8"),
)
_PROCESSES = {
    name: service for name, service in _COMPOSE["services"].items()
    if "build" in service
}
# The services that read a COMPOSED value: Redis is the consumer's, and the
# API's for the `redis` check of /health and /ready (W3-1, app/main.py);
# never the worker's. The database is comms-auth's too since O-4 (its
# signing keys live there): was the three shared processes' until then.
_READS_COMPOSED = {
    "DATABASE_URL": {"comms-app", "comms-worker", "comms-consumer", "comms-auth"},
    "REDIS_URL": {"comms-app", "comms-consumer"},
}


class TestTheHandOver:
    def test_every_setting_of_env_reaches_every_process(self) -> None:
        """A key of `env` that is a setting, passed as itself, `:?`, to
        each process built from the image by its keys (O-1b): a shared
        process -- no COMMS_PROCESS in its environment -- every one; a
        process of a role, exactly the keys of its role (PROCESS_KEYS) and
        the constant that names the role, nothing else. The pair: there
        are four processes, three shared and comms-auth of its role, and
        settings among the keys. Was "every setting to every process": right
        until O-1 added comms-auth -- then "but the pairs of NOT_PASSED"
        (the storage's seam withheld from comms-auth) until O-1b gave it
        its own keys."""
        assert sorted(_PROCESSES) == [
            "comms-app", "comms-auth", "comms-consumer", "comms-worker",
        ]
        settings = [key for key in _ENV if key in _DEFAULTS]
        assert "COMMS_SERVICE_TOKEN" in settings and "TELEGRAM_ENABLED" in settings
        roles = {
            name: service["environment"].get("COMMS_PROCESS", SHARED_PROCESS)
            for name, service in _PROCESSES.items()
        }
        assert roles == {
            "comms-app": SHARED_PROCESS, "comms-worker": SHARED_PROCESS,
            "comms-consumer": SHARED_PROCESS, "comms-auth": AUTH_PROCESS,
        }
        # A key of a role that compose builds (COMPOSED: comms-auth's
        # database since O-4) is built as the shared processes have it --
        # was "each key of a role as itself" until O-4.
        built = _PROCESSES["comms-app"]["environment"]
        for name, service in _PROCESSES.items():
            environment = service["environment"]
            # The variable of a kind of data is the machine's to give, to
            # the services of `accepts` -- compose sets it for none (O-6:
            # comms-auth's profile and texts; was "every key of its role"
            # until then).
            expected = (
                settings if roles[name] == SHARED_PROCESS
                else [k for k in PROCESS_KEYS[roles[name]] if k not in _ACCEPTED_ENV]
            )
            missing = [
                k for k in expected
                if environment.get(k) != (
                    built[k] if k in COMPOSED else f"${{{k}:?}}"
                )
            ]
            assert missing == [], name
            if roles[name] != SHARED_PROCESS:
                assert sorted(environment) == sorted([*expected, "COMMS_PROCESS"]), name
        assert "DATABASE_URL" in PROCESS_KEYS[AUTH_PROCESS]  # the pair of COMPOSED
        # The pair of the kinds of data: comms-auth's keys name them.
        assert set(PROCESS_KEYS[AUTH_PROCESS]) > _ACCEPTED_ENV

    def test_nothing_else_of_env_is_passed(self) -> None:
        """The other way: a key of `env` that is no setting (a seam comms
        gives, a variable of `comms derive`) reaches no process."""
        others = [key for key in _ENV if key not in _DEFAULTS]
        assert "COMMS_API_URL" in others  # the pair
        for name, service in _PROCESSES.items():
            assert [k for k in others if k in service["environment"]] == [], name

    def test_what_compose_builds_is_built_from_its_key(self) -> None:
        assert set(_READS_COMPOSED) == set(COMPOSED)
        for setting, key in COMPOSED.items():
            for name, service in _PROCESSES.items():
                value = service["environment"].get(setting)
                if name not in _READS_COMPOSED[setting]:
                    assert value is None, (name, setting)
                    continue
                assert isinstance(value, str), (name, setting)
                assert re.findall(r"\$\{([A-Z0-9_]+)", value) == [key], (name, value)
