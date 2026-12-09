# COMMS -- product-side integration checklist

This file is the contract a product is written against: comms' API
and its answers, the events and their frame, the outcomes, the profile,
the channels as options of an instance, the seams the product takes and
gives, and how long comms keeps things. The comms repo never touches
the product.

How comms itself is installed -- its networks, its environment, what
the deploy machine reads and checks -- is not here: that is comms'
`primer.yaml` and `deploy/docker-compose.yml`, read by Primer's deploy
machine.

Scope guard: the integration code -- the `notification_request` relay
into the comms stream, calls to the comms HTTP API, and the user-facing
proxy that sets `recipient_id`/`sender` server-side -- lives in the
product repo and is not part of this file.

---

## What changed in 4.5

What 4.5 brings, part by part (the contract's form 4.5, parts A to E),
and what you do to take each. Raise your lock to `>=4.5,<5`; a part you
do not take changes nothing for you -- without a frame of a letter your
emails go as text, as in 4.4. Coming from 4.3, read "What changed in
4.4" below as well.

- **A. The frame of a letter** -- put `email_frame.html` beside the
  `{locale}.yaml` of your set of texts (or of the profile's
  `templates/`), with one `{content}`, and the strings it names under
  `email_frame:` in your sheets: every email composed from the profile
  then goes as HTML in the frame, beside its text. Section 3b.
- **B. The sheet's `html`** -- give a type's `email` sheet an `html`
  field: the letter's HTML in the frame; without it the body goes in
  the frame as paragraphs. Only with the frame. Section 3b, "The
  sheet's `html`".
- **C. The HTML of a letter in the request** -- send `content_html` in a
  `notification_request` of a type with `email`: a letter written anew
  each time, in the frame as it came, its `body` the text part. Section
  3b, "`content_html`"; section 7.
- **D. `comms validate --languages`** -- in your CI, `comms validate
  --profile <profile> --texts <dir> --languages <list>` asks the set
  what the start asks of the instance's languages: every type and
  channel, every string of the frame. Section 3, `TEMPLATES_TEXTS_DIR`.
- **E. What 4.4 left** -- the `texts` mount carries its `env` (`{
  dependency: comms, from: comms, env: TEMPLATES_TEXTS_DIR }`, section 3,
  `TEMPLATES_TEXTS_DIR`); a value of the link "Open" an email refuses
  is named in the email's own words, of the link's value and its limit
  (section 3a); "How long comms keeps things" names a letter to an
  address and the HTML of a letter. Nothing to do.

## What changed in 4.4

What 4.4 brings, part by part (the contract's form 4.4, parts A to H),
and what you do to take each. Raise your lock to `>=4.4,<5`; a part you
do not take changes nothing for you -- 4.4 with your 4.3 passport and
profile is 4.3.

- **A. The sign-in by a code sent by e-mail** -- add `login_email` to
  your options (it needs `email`) and declare the type
  `login.email_code` with its templates; then `start` and `complete`.
  Section 16a.
- **B. The first channel with an address** -- a type may declare
  `delivery: first_with_address`: the bell, plus the first outside
  channel of its list where the person has an address. Section 3,
  `delivery`.
- **C. A missing address is no failure of a channel** -- `no_address`
  stays the delivery's outcome but no longer counts against the
  channel's health. Nothing to do.
- **D. The templates of a package of texts** -- mount the `comms/`
  directory of your package of texts with your `texts` slot (`{
  dependency: comms, from: comms, env: TEMPLATES_TEXTS_DIR }`) and take
  `templates/` out of the profile; every language of the instance then
  needs every type and channel of the set. Section 3, `TEMPLATES_TEXTS_DIR`.
- **E. The inbox's own sheet** -- give a type an `in_app` sheet
  (`title`, `body`): each person's bell in their own language. With
  every channel of a type covered by its sheets, a request may leave out
  `title` and `body`. Section 3.
- **F. The stream keeps no event comms is done with** -- comms deletes
  what it processed from `comms:events`; do not trim the stream
  yourself. Nothing else to do. Section 7, "How long comms keeps
  things".
- **G. A person switches an outside channel off; a letter to an
  address** -- `channels` in the preferences (section 6); a type with
  `address_target: true` takes the target `address`, an e-mail address
  outside the address book (section 3, `address_target`).
- **H. The link "Open" in a letter** -- add `email_open` to your
  options (it needs `email`) and give `EMAIL_OPEN_URL`; the templates of
  the email channel get `{open_link}` and `{button_text}`. Section 3a.

## 3. The product profile

comms carries no product vocabulary: the notification types and their
templates are a per-product artifact (arch #15) that lives in the
PRODUCT repo -- for velo, `comms-profile/` in the repo root
(`types.yaml` + `templates/{locale}.yaml`).

A template sheet names a channel that renders it: `telegram`, `email`
or `in_app`. There is no sheet for `llm`: its letter is the product's
own.

**One file, at most 100 000 nodes unfolded.** A file of the profile --
`types.yaml`, a sheet of `templates/`, a file of the set of texts or of
the overlay -- may share a sheet between types by a YAML anchor. Unfolded
-- every alias counted as the node it names --, a file holds at most
100 000 nodes (a real profile holds hundreds), and an alias inside the
node it names is refused: either would hang every reader of the
profile. comms refuses to start, and `comms validate` names the file.

**The inbox has a sheet too: `in_app`, with `title` and `body`.** The
same file, the same languages, the same variables as the other channels
(`action_data`, `{title}`, `{body}`). Each recipient's inbox entry is
rendered in their language when the delivery is made, and kept with it:
two recipients of one job read it each in their own. A field the sheet
does not have is the `title` or `body` of the request; a type without an
`in_app` sheet shows the request's text, as before. A field the sheet
has wins over the request's.

**When a request may leave `title` and `body` out.** A field the
templates of the instance's default language give in EVERY channel of
the type -- the inbox's and Telegram's `title` and `body`, the email's
`subject` and `body` -- need not come with the request: every recipient
gets it by the language chain (section 3, "Languages"). A field one of
the channels has no template for is required, as before; a request
without it is rejected at intake, naming the field. A request with its
own `email` block (section 7) needs both: that letter renders no
template, so the email closes neither. A request with `content_html`
needs its `body`, with more than whitespace in it: the text part of
that email (section 3b). A field left out is kept empty
in the job -- and it is what a channel shows when its template cannot
render the field: a value of another kind than the template formats
(`{amount:,.2f}` given text) makes the field fall back to the job's
own, which you left empty. The inbox never shows an empty entry: when
no field of the type's in_app sheet renders and the job's `title` and
`body` are both empty, the in_app delivery fails (`message_rejected`).
A request that leaves `title` or `body` out relies on the templates for
them: send values of the kinds your templates format.

**A variable the job does not carry is printed as its placeholder.** A
template field that names a variable absent from the job, a path into
one that does not resolve (`{user[name]}` with no `user` or no `name` in
it), or a variable that is `null` prints its path in braces --
`{paid_amount}`, `{user[name]}` -- where its value would stand; the rest
of the letter renders as usual, in every field: the telegram title,
body and button, the email subject, body and `html`, the inbox's title
and body. A string of the frame of a letter is the one exception: it
drops whole (section 3b). The job is accepted and
the letter goes: the channel's `accepted` row in the job's path names
the paths (`template_unresolved`, section 8). A type with no template
for a field still takes the stored title or body you sent -- your own
text, not a hole in one (see "What it can change" under
`TEMPLATES_OVERLAY_DIR` below, and "What email reads from the profile" in §3a).

**`{x:mask_email}` -- an address, masked.** One format spec is comms'
own, for every channel's template: `{new_address:mask_email}` prints
the address masked by one rule -- the first character of the part
before the `@` and `***`, the `@`, the first character of the domain and
`***`, then the domain's last label when it has more than one:
`anna.k@example.com` prints `a***@e***.com`, `a@localhost` prints
`a***@l***`. A value that is not an address by the strict rule of an
address (the target `address` of `notification_request`) prints `***`. The
start and `comms validate` know it; written with anything beside it
(`{x:mask_email:>9}`) it is refused as any spec Python does not take.

**What a template field may not do.** The start refuses a template that
takes an attribute of a variable (`{user.name}`, `{x.__class__}` -- use
`{user[name]}`), puts a field inside a format spec (`{amount:{width}}`),
or asks a width or a precision above 4096 (`{x:99999999}`).

**What else the start refuses in the templates.** A text that is blank
(`""`, or spaces only) in `templates/{locale}.yaml` -- leave the field out
instead, and the letter takes your own title and body (the default label
for a button). A telegram title and body whose HTML Telegram would not
parse, checked together as they are sent, for a recipient of every
locale of the profile -- each field by the chain the send walks (the
recipient's locale, then the instance's default language), and a variable standing as a
value with a link's characters -- a tag Telegram does not support
(`<div>`, `<br>`), one left open or closed out of order, a raw `<`
(write `&lt;`), a variable in an unquoted attribute (`<a href={link}>`
-- quote it): every letter of the type would be refused. An entry
in `templates/` that is not a `<locale>.yaml` file (`en.yml`, a
directory); a hidden entry (`.gitkeep`, `.DS_Store`) is skipped. No
`templates/` at all is a profile whose letters come as
you write them; a directory beside `types.yaml` and `templates/` is only
logged (`profile_unknown_directory`) -- the start goes on.

**What else the start refuses across the languages.** A type with a
sheet in one language of the profile has a sheet in each: a text falls
back to the instance's default language, and the profile cannot know
which of its languages that is. And at the start, with the instance
known: a profile that has templates but none in the instance's
default language (section "Languages" below). The variables of a type are not held across
the languages: a language may have a variable of its own
(`{topic_line_en}` beside `{topic_line_ru}`).

**How it is delivered: data comms takes.** Your `primer.yaml` names the
directory under the dependency on comms -- `dependencies.comms.data:
{profile: <its path in your repository>}`. On a rollout the copy of the
directory is checked by `comms validate --profile` with the new comms
image **before** the migration; a profile it refuses stops the rollout
there: comms stays on its old image and its old profile. Without
`data: {profile: ...}` comms gets no profile, and its start is refused.

**`comms validate --profile <dir>`** is the loader of comms' start. Exit
0: the profile is good, one line on stdout. Otherwise exit 1, and every
problem on its own line on stderr -- the file, the type, why -- not the
first alone; a templates file that is not YAML is one problem, and the
other files are checked on (a `types.yaml` that is not YAML, or of
another schema version, is reported alone). It knows no instance: each
language of the profile is checked as the default an instance may have,
and that the instance's default language has templates is the
start's to say. Run it
in your own CI on your profile with the comms image you pin.

Consequences:

- editing a template is a commit in the product repo plus a roll-out;
  there is no second copy on the comms side to keep in step;
- a bad template commit is refused before the rollout touches comms; if
  the start refuses what only the instance can say (its default
  language), recovery is to revert that commit and roll out again.

### Languages

comms has no languages of its own: they are its product's, set for each
instance by its passport -- the instance's languages and, among them,
its default language.

**Which language a letter is in.** The recipient's `locale` (section 7,
`user_upserted`) when it is one of the instance's `LANGUAGES` -- a code,
compared exactly: a `locale` of another form (`en-GB`, `EN`) is refused
with the snapshot. Each field is looked up in that language, then in the
instance's default language, then the stored `title`/`body` you sent. A
recipient with no `locale`, or with a language that is not one of
`LANGUAGES` -- `uk` of an instance in `en` and `ru` -- gets the
default's, whatever texts the profile has in that language.

### The type record -- every field

A type in `types.yaml` is a closed record: the fields below and keys in
the reserved `x-` namespace, nothing else -- any other key refuses the
start, named, with this list. Every field is optional; one not declared
takes the value in the third column. This table is the one place the
record is written down: the sections below and section 11 explain some
fields further, and do not repeat them.

| field | value | when not declared | what it does |
|---|---|---|---|
| `category` | a non-empty string, at most 50 characters -- the product's own key, never interpreted (not on an llm type) | none | the preference category: a recipient who muted it is not sent the type (section 6); a type without one is never muted |
| `channels` | a non-empty list of distinct names from `email`, `in_app`, `llm`, `telegram`; `llm` goes alone | `[in_app]` | where the type is delivered; a request never names a channel |
| `address_target` | `true` or `false` (not on an llm type); `true` needs `channels: [email]` | `false` | whether a request may send the type to an address outside the address book (`address_target`, below) |
| `delivery` | one of `every`, `first_with_address` (not on an llm type); `first_with_address` needs a channel besides the inbox | `every` | which of the channels a recipient gets: each one, or `in_app` and the first other channel with their address (`delivery`, below) |
| `lane` | one of `interactive`, `critical`, `normal`, `bulk` | `normal` | the lane its jobs travel in (`lane`, below) |
| `push_on` | one of `outcome`, `outcome_and_deferral`, `none` | `none` | what comes back on the push stream (section 10) |
| `recipient_schedule` | one of `respect`, `bypass` (not on an llm type) | `respect` | whether its deliveries wait for the recipient's allowed periods (`recipient_schedule`, below) |
| `expires_after` | a duration: a whole number and `s`, `m`, `h` or `d` -- `30s`, `15m`, `24h`, `7d`; at most `3650d` | none | how long a request of the type stays deliverable; a request's own `expiry_at` wins (section 7) |
| `retry_max_attempts` | an integer, 1..100 | `3` by default | how many times one delivery is attempted -- a number, never a condition |
| `retry_backoff_seconds` | an integer, 0..86400, not above the cap of the waits -- `600` by default | `30` by default | the first wait between attempts, in seconds (0 = none); the waits grow from it up to that cap |
| `max_body_chars` | an integer, 1..5000 (not on an llm type) | `5000` | the longest body a request of the type may carry; a longer one is refused at intake |
| `llm_sets` | a list of names of the key sets the instance defines (the llm kind only, required there) | none | the key sets the model call goes through, in order (section 11) |
| `answer_keep` | a duration, as `expires_after`, not longer than the notification history -- `90d` by default ("How long comms keeps things") (the llm kind only) | `24h` | how long the model's answer is kept after it came (section 11) |
| `max_audio_bytes` | an integer, 1..20971520 (the llm kind only) | `2097152` | the largest audio body a job may link to, in bytes as fetched (section 11) |

**A telegram letter has Telegram's limits.** `max_body_chars` bounds the
body a request carries; Telegram bounds the whole text it is sent -- the
title, the body and the template's own text together: at most 4096 characters
once its markup is read (an emoji is one character, a tag none, `&amp;`
one), at most 32768 bytes as sent, and not empty once read. A letter
certain to be past one of them is `failed`, `message_rejected` on its first
attempt, Telegram not asked; the delivery's text names the size and the
limit, never the letter. A letter Telegram itself refuses for the same
reasons is `failed`, `message_rejected` on that attempt too -- never
retried until it expires.

### `TEMPLATES_TEXTS_DIR` -- the set of texts

The templates may come apart from the profile: a **set of texts** --
`{locale}.yaml` files directly in one directory, each of the shape of
`templates/{locale}.yaml` -- and, if you want one, `email_frame.html`,
the frame of a letter (section 3b). On a box it is the `comms/` directory of your
package of texts: your `primer.yaml` gives it with the second `mount`
of the `texts` slot, `{ dependency: comms, from: comms, env:
TEMPLATES_TEXTS_DIR }`; the machine copies it read-only and names its
path under `TEMPLATES_TEXTS_DIR` in every process of comms. The `env`
of the mount is the variable comms takes the set under -- comms'
`accepts.texts.env`, `TEMPLATES_TEXTS_DIR`: the machine refuses a mount
of a dependency without `env`, and one whose `env` is not the variable
the dependency accepts the kind under. No package, no variable: the
templates are the profile's `templates/`, as before.

**The set replaces, never merges.** With `TEMPLATES_TEXTS_DIR` set the
templates are the set's alone, and a profile that has `templates/` too
-- an empty one as well -- refuses the start, naming both: no text is
taken over another without a word. Every check of `templates/` above
holds for the set, its findings naming `TEMPLATES_TEXTS_DIR/<locale>.yaml`.
The text overlay (below) lies over the templates in effect -- the set's.

**Every language of the instance.** With a set the start asks more
than of `templates/`: every language of `LANGUAGES` -- the default among
them -- has every type and channel the set has templates of; a missing
one refuses the start, each named by language, type and channel -- and,
with the frame of a letter, every string the frame names (section 3b),
each named by language and string. A profile's `templates/` keeps the
rule above (every language of the profile has every type).

**Two checks before a rollout.** The machine runs **`comms validate
--texts <dir>`** on the copy before the migration: the set by itself --
the form of its files, the channels and fields, the domain fence, the
Telegram text, the frame of a letter, its strings and the email's
`html` (section 3b), the languages among its own; no profile is in that
container, so whether a type is declared is not asked. A set it refuses
stops the rollout there. Your CI runs **`comms validate --profile
<profile> --texts <dir>`**: the profile with the set as its templates,
every check of the start but the instance's languages, which only the
start knows -- unless you name them: **`comms validate --texts <dir>
--languages <list>`**, with `--profile <profile>` or without, asks the
set the start's coverage of those languages (every type and channel,
every string of the frame), the list of the form of `LANGUAGES` (`en,ru`);
a list of another form, or `--languages` without `--texts`, is a wrong
command line, exit 2. A new tag of the package is a rollout that
restarts comms.

### `TEMPLATES_OVERLAY_DIR` -- the text overlay

One image and one profile can serve several installations whose
wording differs. The difference lives in a second, optional directory:
the **text overlay**. For comms it is a folder of texts and nothing
more -- comms knows nothing of whose installation it is, and does not
require it to cover every locale of the profile (that check is the
product's).

**Seam.** `TEMPLATES_OVERLAY_DIR` names the directory inside the
container; empty or absent -> no overlay, the texts in effect (the
profile's, or the set's) exactly as they are. On a box it has no mount -- the machine has no kind of data for
it -- so it is empty there, and the overlay is off.

**Form.** `{locale}.yaml` files directly in the directory -- no
`types.yaml`, no `templates/` -- each of the shape of
`templates/{locale}.yaml`:

    {type: {channel: {field: text}}}

Every leaf replaces exactly the profile's leaf at the same locale,
type, channel and field; every other text stays the profile's. One
field alone is fine: a title from the overlay over the profile's body.

**What it can change: the texts comms renders from a template, and
nothing else.** Today that is the telegram `title`, `body` and
`button_text`, the email `subject`, `body`, `button_text` and `html` (held
to the rules of a letter's HTML, section 3b), and the inbox's
(`in_app`) `title` and `body` -- whichever of them the profile itself
has for that type, channel and locale. The frame of a letter and its
strings are never the overlay's. The channels show the
`title`/`body` the product sent whenever the profile has no template for
a field. Those stored texts are the product's; the overlay never
touches them.

**What it cannot change:** types, channels, lanes, schedules, retries
-- any field of a type record lives in `types.yaml` only. Nor can it
add a locale, a type, a channel or a field the profile does not have,
or a presentation flag (`disable_preview`, `silent`).

**Variables.** A text may use `{title}`, `{body}` and the variables
the profile's own templates of that type use in any locale and
channel. A type declares no variable list; the profile's texts are the
record of what the product sends for it.

**Startup refusals** -- comms does not start, and the log names the
file and the place, every problem at once:

- the directory does not exist, or is not a directory;
- an entry that is not a `{locale}.yaml` file (a subdirectory, `.yml`,
  a README, a dot-file);
- unparseable YAML; an empty file; a file, type or channel that is not
  a non-empty mapping; a key declared twice;
- a locale with no `templates/{locale}.yaml` in the profile; a type,
  channel or field the profile does not have there; the `in_app`
  channel; a field that is a presentation flag;
- a text that is not a string, is blank, fails the same checks as the
  profile's templates (format spec, `{user.name}`, a domain literal),
  or uses a variable the type does not have.

A broken overlay is never dropped in favour of the profile's text. An
existing **empty** directory is legal: zero overrides, and the startup
log says so with the path (`profile_overlay_installed`, `overrides=0`).

Example -- one type, one field, one locale (`en.yaml`):

    order_ready:
      telegram:
        title: "Your booking for {title} is confirmed"

### `lane` -- which lane a type's jobs travel in

comms delivers in four lanes, each with its own budget: its own
selection of due jobs, its own number of jobs per pass, its own number
of jobs in work at once, its own slots for channel calls, its own loop
in the worker. A backlog or a slow channel in one lane takes nothing
from another. A type declares its
lane in its record in `types.yaml`:

    lane: interactive

| value | for | the type's jobs | jobs in work at once | channel calls at once |
|---|---|---|---|---|
| `interactive` | someone waits for the answer right now (a login code) | small passes, a few slots of their own | 2 | 2 |
| `critical` | a failure costs money | capacity no other lane can take | 2 | 2 |
| `normal` | notifications | today's behavior -- the default, for a type that does not declare it | 4 | 20 |
| `bulk` | large sends | may wait; one slot, so a mass send never holds anyone else's | 1 | 1 |

What a lane does: it ISOLATES. A bulk backlog of any size does not delay
an `interactive` job by one pass, and a slow channel call in one lane
does not hold another lane's loop.

Inside a lane, several of its jobs are in work at once (the table's last
two columns). Each holds one of the lane's places to the end of its
attempt, and their channel calls share the lane's slots. A slow call
holds one place, not the lane: the lane's other jobs go on in the rest,
until every place is held by a slow call. `bulk` has one place: its jobs
go strictly one after another. Jobs of one lane are started oldest
first; those in work at once may end in any order -- two jobs of one
lane to one person may arrive in either order. Each worker names these
numbers in its startup line, `lane_budgets` (`jobs`, `concurrency`).

What a lane does NOT do. It is not a priority: no lane is picked before
another, each simply has its own. It passes no gate: a mute, the
recipient's schedule (unless the type declares `recipient_schedule:
bypass`, below), the retry rules and `expiry_at` behave as for any
type. And it does not make a channel faster: a slow provider is as slow
in `interactive` as anywhere -- only no longer at anyone else's cost.

A job is picked up as soon as it is accepted, in every lane: accepting
it wakes the loop of its lane in each worker that takes that lane, so an
idle worker does not hold it for its poll interval. The wake only speeds
things up: a lost one (the worker's listening connection down) falls
back to the poll -- up to a minute later by default -- and
never loses the job. A job that becomes due later (a `scheduled_at` in
the future, a retry) is picked up by the poll once due.

A lane outside the four refuses startup, like every other field. The
value is taken when the request is accepted: a job keeps the lane its
type had then, whatever a later profile says.

Each lane bounds one channel call: 30 seconds by default (the llm
channel has its own bound, section 11).

### `recipient_schedule` -- a type that does not wait for the schedule

A recipient's schedule (section 6) holds every delivery outside their
allowed periods until the next one opens. A type the person is waiting
for RIGHT NOW -- a login code, a password reset -- cannot wait for the
morning: its `expiry_at` runs out first and it never goes. Such a type
declares, in its record in `types.yaml`:

    recipient_schedule: bypass

| value | the type's deliveries |
|---|---|
| `respect` | wait for the recipient's next allowed period -- the default, for a type that does not declare it |
| `bypass` | go at any hour, the recipient's schedule notwithstanding |

What `bypass` does NOT do: it does not pass a mute. A recipient who
switched the type's category off gets nothing, at any hour. A type with
no category cannot be muted either way -- that is the category's rule,
not this field's. Nothing else changes: retries, a provider's "come back
later", `expiry_at` behave as for any type.

The value is taken when the request is accepted: a job keeps the one
its type had then, whatever a later profile says.

### `delivery` -- the first channel with the recipient's address

A type routed to several outside channels sends each recipient a
message in each of them -- and a person without Telegram is a failed
`no_address` delivery in Telegram every time. A type that needs to reach
the person once, by whatever they have, declares:

    delivery: first_with_address

| value | a recipient's deliveries |
|---|---|
| `every` | one in each channel of `channels` -- the default, for a type that does not declare it |
| `first_with_address` | `in_app`, when `channels` lists it, plus ONE of the other channels: the first in the order of `channels` that is on for the instance and has the recipient's address |

Example: `channels: [in_app, telegram, email]` -- the inbox, plus
Telegram for a person with a Telegram id, else e-mail.

What has an address: Telegram -- a Telegram id; e-mail -- an address
comms can send to, which is not one with a line break, a space, a comma
or a semicolon, or without an `@` between two parts (the address book,
section 7, takes these; such an address counts as none). A channel
switched off on the instance (section 3a), or by the person in their
preferences (section 6), is passed over like one without an address --
and a person who switched off every channel of the list besides
`in_app` gets no `no_address` delivery.

When none of the channels that are on has the recipient's address, the
recipient still gets ONE delivery, in the first of them, and it is
`failed`, `no_address` -- your address book's gap, seen in the journal
and by key (section 8); it is no failure of the channel in its health
(section 5). When none of the type's channels besides `in_app` is on at
all, that one delivery is in the first of them and ends in "channel
unavailable" (section 3a). A recipient who muted the type's category
gets nothing, as with `every`: comms does not move on to another
channel for them.

The channel is chosen when the job is resolved, once per recipient, by
the addresses and the instance's channels as they are then; a delivery
keeps its channel to the end, so an address that comes or goes while it
waits does not move it. The value of the field is taken when the
request is accepted, like `recipient_schedule`. A type that declares
`first_with_address` with `in_app` alone in `channels` -- nothing to
choose from -- refuses the start, named; so does the field on an llm
type.

### `address_target` -- a letter to an address outside the address book

A letter to an address that is no recipient's -- the old address of a
person who changes theirs, say -- goes by a request like any job, with
`target_type: address` and the address as `target_value` (section 7).
Only a type that declares it takes such a request:

    account.email_changed:
      channels: [email]
      address_target: true

The type has the email channel alone; anything else beside
`address_target: true` refuses the start, named. A request with the
target `address` for a type without it is rejected at intake, naming
the type. The type may still take the other targets.

What comms does with it: one email delivery without a recipient -- no
recipient row is made, no mute or channel switch is asked, the address
book is not read --, to the address as it was sent, composed from the
type's templates (a request with its own `email` block is rejected:
the letter is the templates'), in the request's `language` or the
default. The address is kept only to send it, and cleared at the job's
outcome; the job itself keeps none -- its `target_value` is empty
(section 8) -- and no log line carries it. The variables are your
`action_data`, as for every letter: `{old_address}`, `{new_address}`,
written as you like, `{new_address:mask_email}` masked (above). The
key, the terms and the journal are a job's as always.

## 3a. How a product declares its channels

Every product has a different set of delivery channels, and a channel
it does not have is not a failure -- it is a design decision. One rule
expresses that, and it is the only mechanism:

**A channel is an option of the instance, and nothing else decides
it.** The instance's passport switches it on or off. A channel exists
on a deploy when comms implements it and its option is on; a channel
comms does not implement is absent everywhere. `in_app` is no option:
it is always on -- its delivery is the row the inbox reads, nothing
leaves the process. What an instance has, comms says per channel in
`GET /api/v1/channels/health` (`state`, section 5).

**An inbox entry leaves with its job's `expiry_at`:** once it has
passed, the in_app delivery is gone from the inbox page and from the
`unread` badge of every answer, `read` on it is 404 `not_found` and
`read-all` does not mark it, while the job, its deliveries included, is
still read by its key (section 8) until retention removes it ("How long
comms keeps things").

**A request never names a channel.** The profile routes each type to
its channels (`types.<type>.channels`). A request that still carries
`channels` (or any other unknown field) is rejected at intake and
recorded under its key.

**A type routed into a switched-off channel is accepted, and its
delivery there is the outcome "channel unavailable".** The profile
loads; a job of the type is accepted; its delivery into the switched-off
channel is `failed`, class `configuration`, at once and without
retries, and says so in the log (`delivery_channel_unavailable`) and in
the delivery row, whose `error_message` names the flag:

    channel 'email' is not available on this deploy: not configured (EMAIL_ENABLED=false on this deploy)

The job's other channels go as usual: a job for `[in_app, email]` with
email off is `partial_sent`, its `in_app` delivery `sent`; a job whose
every channel is off is `failed`. A type that declares
`delivery: first_with_address` passes a switched-off channel over for
the next one (section 3, `delivery`). It is never reported as a success. An
llm job with the llm channel off is accepted the same way -- its
`llm_audio` link included, which is then not checked against the
product's storage (section 11) and never fetched -- and its one
delivery is that outcome. A product that cannot do without a channel
guards it with its own `options_required`; comms does not refuse the
start for it. The same outcome meets a job accepted while a channel
was on, delivered after a restart that switched it off.

**What the provider's answer means.** For each email, by the provider's
status: any `2xx` is its acceptance -- the delivery is `sent` (accepted is
not delivered; what happens after is the provider's). `401`, `402`, `403`,
and a `400` or `404` whose JSON message names the sender -- a domain the
provider does not have (`404`, "Domain not found"), one not verified, a
sender outside it -- are the channel: `failed`, `configuration`. `429`
waits the provider's `Retry-After`, or is retried without one; `408` and
`5xx` are retried. A redirect (`3xx`) is the channel too: the address
comms sends to is not the provider's API. Every other answer -- a `400`
on the recipient, a `404` that names no sender -- is this email:
`failed`, `message_rejected`.

**What email reads from the profile.** Its own fields under its own
channel: `{type: {email: {subject, body}}}` -- and, with the frame of a
letter, `html` (section 3b). Nothing new enters the
profile contract, and a profile that declares neither field stays
valid -- the subject falls back to the notification title, and, when
that is blank, to the type key, because an empty subject is filed as
spam. The body falls back to the stored body and never to another
channel's template, whose markup would arrive as raw characters.
Declaring email templates does not make a notification use the channel:
the channel list comes from the type's record in the profile
(`channels`), taken when the request is accepted, and from nowhere
else.

**The link "Open" of a letter: `email_open`.** An option of the
instance, no channel, off until the passport switches it on; it needs
the option `email` -- an instance with `email_open` and without `email`
does not start, the refusal naming both. With it on, the machine asks
for one parameter more, `EMAIL_OPEN_URL`: the address of your app --
the scheme `https`, a host, a port of 1-65535 and a path if you want
them, no query, no fragment, no user or password; visible ASCII
characters alone (a host beyond ASCII in punycode), none of the
backslash, the double quote or the angle brackets; another refuses the
start, naming the key and never the value. Then every email composed from the profile has two variables more:
`{open_link}` -- `<EMAIL_OPEN_URL>/open/<value>`, the value built from
the job's `action_data` by the very rule of the telegram link (`action`,
or `action__param` with one parameter; at most 64 characters of
`[A-Za-z0-9_-]`; section 7) -- and `{button_text}`, the sheet's own
`button_text` field of `email` rendered like the subject and the body.
A job with nothing to link, or a sheet without the field, gives `""`;
comms writes no label of its own -- how the link shows is your
template's; the one markup comms writes is the paragraphs of a body
made HTML in the frame of a letter (section 3b). A value the rule refuses fails the email:
`failed`, `message_rejected` -- one check for both channels, its words
each channel's own: the email's speak of the link's value and the
limit, the telegram link's of its `startapp` value and the Telegram
limit; both begin `deep link:`.
Off, both variables are `""` and the value is neither built nor
checked. Your own email (below) takes neither.

**Your own email.** A request may carry the email ready-made -- the
`email` block of `notification_request` (section 7): `subject`, `text`
and, if you want one, `html`. Then the provider gets exactly these:
the subject, the text and the HTML as you sent them, with the same
sender, the same single recipient and tracking off as every other
email. Nothing of the profile is used for that email -- neither the
`subject` and `body` templates of the email channel nor the job's
`title` and `body`, which stay the letter of the other channels. comms
rewrites nothing: no variables are filled in, nothing is escaped, cut
or cleaned, the HTML is not sanitized or checked. The subject is one
line: a subject with a line break (`\r` or `\n`) is rejected at intake
-- comms refuses it rather than clean it, for the email is yours; a tab
or two spaces in a row go as they are. The sender and the single
recipient are comms', whatever the block holds. Send the text always:
it is the version of the message for a client that shows no HTML, and
an HTML message without one is a common reason to be filed as spam. One
block per job -- every recipient of a group job gets the same email; a
person who muted the type's category gets none, as before. Without the
block the email is composed from the profile as described above:
without the frame of a letter as text, as before 4.5; with it, in the
frame (section 3b).

**One delivery path.** There is no SMTP fallback, deliberately: a
second path no deploy exercises rots from the first day. The
consequence is worth stating -- while the provider is unreachable, mail
does not go out at all. Delivery is retried, and products that send
codes re-send them on request.

**No tracking.** comms sends every message without the provider's
tracking: clicks and opens are switched off in each request, whatever
the domain's own tracking settings say, so links arrive as the product
wrote them. One thing a request cannot switch off: the unsubscribe
footer is a setting of the product's mail DOMAIN at the provider, with
no per-message option -- keep it off, or a footer with an unsubscribe
link lands in every message, a login code's included.

**Time.** A product that mails short-lived codes should set `expiry_at`
on the notification to the life of the code. Delivery is retried on
transient failures, and when the provider asks to be retried later the
service honours the wait it names -- which can exceed the life of a
code by a wide margin. `expiry_at` is what stops a delivery that has
outlived its point; without it the service has no way to know.

**The sign-in is an option too, and no channel: `login`.** With it
comms signs a person in through Telegram for the product (section 16).
It needs the option `telegram`: the sign-in is the bot's, so an
instance with `login` and without `telegram` does not start -- comms
refuses its start, naming the option and the channel. The product
declares both in its own `options`, and the instance's passport switches
them on; the deploy machine refuses an option the product does not
declare. With `login` on, the machine asks the instance's owner one
question more, `TELEGRAM_LOGIN_CLIENT_SECRET` -- the Client Secret of the
bot's sign-in, from BotFather (section 16); the product neither gives
nor reads it. The option is off until the passport switches it on. Off,
the sign-in's routes do not exist -- `POST /api/v1/login/start` and
`POST /api/v1/login/complete` answer `404` `not_found`, as any unknown
route -- and nothing else of comms differs from an instance without it.

The link "Open" of a letter is an option of the same kind:
`email_open`, needing `email` -- see "The link "Open" of a letter" in
§3a.

## 3b. Letters in HTML -- the frame of a letter

An email composed from the profile may go as HTML in your brand's
**frame of a letter**, beside its text. Without the frame every letter
goes as text, as before; your own email (section 3a, "Your own email")
never goes through the frame. Every rule below is comms'; how the letter
looks in a mail client is your markup's.

### `email_frame.html` -- the frame of a letter

**The file.** `email_frame.html` beside the `{locale}.yaml` sheets of
your templates -- in the set of texts (section 3,
`TEMPLATES_TEXTS_DIR`), or in the profile's `templates/` without one.
One for the brand, for every letter. No file: letters go as text.

**Its placeholders.** `{content}` -- where the letter goes, exactly one
--, and beside it only `{subject}`, `{open_link}`, `{button_text}`,
`{app_url}` and the frame's strings `{frame_<name>}` (`<name>` of
`[a-z0-9_]`), none with a format spec or a conversion. No variable of
the letter (`action_data`): the frame is one for every letter; the
letter's variables live in the strings.

- `{content}` -- the letter: the sheet's `html`, or the request's
  `content_html`, or the body (below);
- `{subject}` -- the letter's subject, as it goes;
- `{open_link}`, `{button_text}` -- the link "Open" and its label
  (section 3a), `""` without them;
- `{app_url}` -- `EMAIL_OPEN_URL` of the instance with the option
  `email_open` on, without a trailing `/` (`{app_url}/brand/logo.png`);
  `""` with it off.

**Its strings -- `email_frame:`.** A section of a sheet,
`{locale}.yaml`: a name and its string, markup of the brand and
variables -- the letter's (`action_data`, `{title}`, `{body}`) and
`{app_url}`, `{open_link}`, `{button_text}`, `{subject}`:

    email_frame:
      logo: '<img src="{app_url}/brand/logo.png" alt="Brand" width="120">'
      unsubscribe: 'Unsubscribe: <a href="{unsubscribe_url}">link</a>'
      footer: 'Brand, support 24/7'

A string is looked up as a template is: the recipient's language, then
the instance's default language (section 3, "Languages"); a string no
language has is `""`.

**A string is optional by one rule.** A string that names a variable
the letter does not carry -- absent, a path that does not resolve, or
`null` -- or carries as `""` is `""` as a whole: no empty link stays in
the letter, nothing is printed in its place, and nothing of it is noted
(no `template_unresolved`, section 8). `{frame_unsubscribe}` is gone
from a letter without `unsubscribe_url`, `{frame_logo}` with an empty
`{app_url}`. A string without variables, or with variables every letter
has (`{subject}`), never drops. A value of spaces is a value. A string
that cannot be rendered -- a format spec over a value of another kind --
is `""` too, and comms' log names it (`email_frame_string_render_error`)
with the class of the error, never the text.

### The sheet's `html`

The sheet `email` of a type takes a third field beside `subject` and
`body`: **`html`**, optional.

- **Only with the frame.** A sheet with `html` in texts without
  `email_frame.html` refuses the start and `comms validate`, named: one
  field does not mean two things by whether a frame is there.
- **The frame and `html`:** `html` is the `{content}`; the body still
  goes as the letter's text part.
- **The frame without `html`:** `{content}` is the body made HTML -- a
  paragraph (`<p>`) for each block of lines between blank lines, a
  single line break a `<br>`, every character escaped.
- **Its variables** are the body's: `action_data`, `{title}`, `{body}`,
  `{open_link}`, `{button_text}`, `{x:mask_email}`. A variable the job
  does not carry prints its placeholder, as in every template (section
  3), and is noted (`template_unresolved`).
- **Its language** is the body's: `html` is taken from the step of the
  language chain whose sheet gave the body -- a Russian body is never
  wrapped in an English `html`. A type whose body has no template in
  any language takes `html` by the chain, as any field, and its text
  part is your `body`.
- **An `html` that cannot be rendered** -- a format spec over a value
  of another kind -- is dropped as a body that cannot be rendered is:
  `{content}` is then the body made HTML, and the letter goes.
- The letter of a code (section 16a, `login.email_code`) is composed
  the same way.

### `content_html` -- the HTML of a letter in the request

For a letter written anew each time -- an announcement, a bulletin --
a `notification_request` may carry its HTML: **`content_html`**
(section 7), a string. It becomes the frame's `{content}` as it came:
it is no template -- no variable is filled in, nothing is escaped,
nothing of it is read but the three tags below. It is your trusted
markup: a text of a person of yours that goes inside it, you escape
yourself before you send it -- comms looks at the three tags alone.

- **Refused at intake, naming the field** (never the value): a value
  that is no string or is blank; more than 100000 bytes in UTF-8; a
  `<script>`, `<iframe>` or `<form>` tag, in any case -- found without
  parsing, where a browser would open one, a comment or an attribute's
  value included; with the `email` block (two sources of one email);
  without a `body` that has more than whitespace in it -- the body is
  its text part; a type without `email` among its channels; texts with
  no frame of a letter; the target `address`. `null` is none.
- **The letter:** `{content}` is `content_html`; the text part is the
  request's `body` -- never a sheet's: the two parts of one letter say
  one thing. The sheet's `html` is not read. The inbox and Telegram take
  `title` and `body` as always.
- **A frame gone before the send** (the texts changed between the
  intake and the send): the email goes as text, without `content_html`,
  and comms' log says so (`email_content_without_frame`, the job and
  the delivery, never the HTML). It is never sent outside a frame.
- It is kept with the job ("How long comms keeps things").

### What every HTML of a letter holds to

The frame, each string of it, each sheet's `html` -- checked at the
start and by `comms validate`, every problem named with its file and
place. The checks catch the mistakes of an author; they are no guard
against one: the markup is read by Python's parser of HTML, not by a
browser, and in a disputed form (a broken tag, a quote left open) a
mail client may read it otherwise than the check did.

- **It parses, and its tags balance:** every element is closed
  explicitly -- `</p>`, `</li>`, `</td>` included --, the void ones of
  HTML (`<br>`, `<img>`, `<hr>`, `<meta>` ...) never; no `<` left open.
- **No `<script>`, `<iframe>` or `<form>`**, in any case.
- **Addresses:** every address a client reads -- the attributes of a
  link of any tag (`href`, `src`, `action`, `background` ...), each
  candidate of `srcset`, `url(...)` and `@import` of the CSS of a
  `style` attribute or a `<style>`, the `url=` of a meta refresh -- is
  `https:` or `mailto:`, or has no scheme (a path, an `#anchor`, an
  address a placeholder begins: `{app_url}/...`, `{open_link}`). Any
  other scheme (`http:`, `javascript:`, `data:`, `tel:` ...) and
  `//host` are refused. Your app's own address is `{app_url}` and
  `{open_link}`; the brand's constant ones -- its site, its policy, its
  support -- are literal `https://...` and `mailto:...`. The fence of
  domains of the text templates (subject, body, Telegram, the inbox) is
  not the HTML's.
- **A picture is a link** -- `https://...`, or `{app_url}/...`; a
  `data:` one is refused as any other scheme, and a letter has no
  attachments.
- **Braces:** placeholders are templates of the Python format, as every
  text of the profile -- a literal brace, a rule of CSS in a `<style>`,
  is doubled: `p {{ margin: 0 }}`; a `style="..."` attribute is
  written as usual.
- **At most 100000 bytes in UTF-8** each -- the frame, a string, an
  `html`; and `content_html` the same (above).

**Escaping is Telegram's.** The markup of the frame, of its strings and
of `html` goes as it is; every value of a variable -- and the frame's
own `{subject}`, `{open_link}`, `{button_text}`, `{app_url}` -- is
escaped (`&`, `<`, `>`, `"`, `'`). That keeps a value inside the text
and inside the value of an attribute IN QUOTES (`href="{open_link}"`).
In an attribute without quotes (`href={open_link}`), or inside CSS --
a `<style>`, a `style="..."` --, a value can step out of its place:
quote every attribute a value goes into, and keep values out of CSS --
that is the author's of the markup, comms does not check it. Bold and
links around a value are the template's: `<b>{version}</b>`;
markup inside a value shows as its characters. comms does not read the
values of variables otherwise: it neither checks their schemes nor the
`on*` attributes of your markup; the HTML of your own email (section
3a) is not checked at all.

**The overlay** (section 3, `TEMPLATES_OVERLAY_DIR`) may replace a
sheet's `html` the profile has, held to the same rules; it never
touches the frame or its strings.

**Every language of the instance.** With a set of texts the start --
and `comms validate --texts <dir> --languages <list>` -- asks every
string the frame names of every language of `LANGUAGES`, by its name:
a string that drops for a letter at the send is there all the same.
With the profile's `templates/` the start asks each string of the
instance's default language, and `comms validate` without an instance
asks it of some language of the profile.

## 5. The resource protocol (F1.4)

Every resource route -- recipients, threads, messages, sections, read
pointers, preferences, the inbox, reading a job by its key (section 8)
-- speaks the same language as a job.

**One form of refusal.** Every error response of every route has one
body, with a class a program can branch on:

    {"error": {"class": "<class>", "message": "<text>", "fields": [...]}}

| status | class | when |
|---|---|---|
| 400 | `bad_request` | the request could not be read -- a body that is not UTF-8 JSON, or one nested deeper than its JSON can be read on a route that takes a body model; any other client status this table does not list travels with this class too. Fix the request; repeating it changes nothing |
| 401 | `unauthorized` | the service token is missing or wrong -- asked first, on every path but `/health` and `/ready`, before anything of the request is read: without it an unknown route, another method, a body of any size or shape is this 401 too |
| 403 | `forbidden` | the actor has no role in this thread |
| 404 | `not_found` | the entity or the route does not exist (a route: with the token) |
| 404 | `login_unknown` | the sign-in's `state` was never given by `start`, or its attempt is older than a day (`POST /api/v1/login/complete`); the same of an `attempt` (`POST /api/v1/login/email/complete`). Begin the sign-in again |
| 405 | `method_not_allowed` | the route exists, the method does not (with the token) |
| 409 | `conflict` | a key or a version is taken by other content; a thread claimed by another operator, or changed by another call while it was being assigned or released (section 14) |
| 409 | `stale_snapshot` | a recipient snapshot or deletion older than the stored one |
| 409 | `recipient_deleted` | the recipient was deleted -- nothing re-attaches to it |
| 409 | `login_replayed` | the sign-in's attempt was taken already: a repeated `complete` (`POST /api/v1/login/complete` or `POST /api/v1/login/email/complete`), even while the first is still running. Do not repeat; begin again |
| 410 | `cursor_expired` | a changes cursor older than the retention period (section 9) |
| 410 | `login_expired` | more than 10 minutes since the sign-in's `start` (`POST /api/v1/login/start` or `POST /api/v1/login/email/start`). Begin again |
| 410 | `code_exhausted` | the fifth wrong code of a sign-in by e-mail (`POST /api/v1/login/email/complete`): its attempt is closed, a right code too is refused now. Begin again |
| 413 | `bad_request` | the request's body is larger than 1048576 bytes (1 MiB) -- refused before it is read, with or without a `Content-Length`; the largest body the field limits allow is about 30 KB |
| 422 | `validation` | the input is wrong; `fields` names each input. A string in the body the database cannot store -- a NUL character or a lone surrogate, in a value or a key, at any depth -- is refused so, naming the top-level field and never its value; in the query string -- a NUL (`%00`) in a parameter's value or name, on every route -- so too, naming the parameter and never its value. A boolean or integer field takes that JSON type only: `true` is not an integer, `"1"` is not one either, `"no"` or `0` is not a boolean (the snapshot's `telegram_id` and `active`, a preference toggle, a thread's `priority`); a time that leaves the range once moved to UTC (`0001-01-01T00:00:00+05:00` as a read pointer) is refused, and so is a body nested deeper than its JSON can be read on a route that takes no body model -- on one that does, the framework answers `400` `bad_request` (above) |
| 422 | `code_wrong` | the code of a sign-in by e-mail is wrong and its attempt lives (`POST /api/v1/login/email/complete`); the `error` carries `attempts_left`, the wrong codes the attempt still takes -- 4 after the first, 1 after the fourth. Let the person try again |
| 422 | `provider_refused` | Telegram refused the code exchange -- a wrong, used or expired code, another `redirect_uri`, a wrong client secret. Begin again; on every one, check the secret and the bot's Redirect URIs (Allowed URLs in Telegram's documentation) |
| 429 | `rate_limited` | a sign-in by e-mail over a limit -- of its address, of the `client_ip` given, or of the `link_key` (`POST /api/v1/login/email/start`); with `Retry-After`, the whole seconds until a start of the same would be taken. Nothing was started; begin again after it |
| 500 | `internal` | our defect; the text carries nothing from it |
| 502 | `id_token_invalid` | Telegram's `id_token` is missing or does not pass the checks of the sign-in. The sign-in is refused; repeats are a reason to read comms' log |
| 503 | `unavailable` | a transient failure of comms' database -- a deadlock, a lost or refused connection, a restart, an overload; with `Retry-After: 1`. The outcome is unknown: repeat the same request |
| 503 | `provider_unavailable` | Telegram did not answer, answered other than 200, or not a JSON object -- on the code exchange or on its keys. Begin again later |

The message is for a human; the class is the contract. `fields` comes
with `validation` alone; `attempts_left` -- the wrong codes the attempt
still takes -- with `code_wrong` alone (section 16a).

**The request id.** Pass the `X-Request-ID` of your own request into
every call of comms, `/health` and `/ready` included (protocol 9.6).
comms keeps it when it is of the form `[A-Za-z0-9._-]{1,128}`; any
other -- absent, empty, longer, with a space or a line break -- is
replaced by an id comms mints. Of several `X-Request-ID` headers the
last is taken and judged alone: a malformed last one is replaced, never
an earlier one used. Every response carries the id the request was
served under in its own `X-Request-ID` -- the `401` of the token, the
`413` of the body and a `500` too -- and every log line comms writes
for the request names it in `request_id`.

**A write is answered after its commit.** Every route that writes
answers only once what it wrote is committed: a 2xx means the row is
there. A commit that fails is the answer -- a 503 or a 500 -- never a
success with nothing behind it.

**503 `unavailable`: the outcome is unknown -- repeat the same
request.** A connection lost on the commit itself may have taken the
commit with it or not; comms cannot tell, and neither can you. So
repeat the request as it was -- with the same `Idempotency-Key` where
the call takes one (`POST /threads`, `POST /threads/{id}/messages`, the
variant routes); every other write is safe to repeat by construction
(the table below). A repeat after a write that did land answers as the
first would have. A 503 that comes back every time is a defect of ours,
not a moment of the database: a misuse of a connection looks to comms
like a lost one, and is retried the same way until it is not.

**One way to page.** Every listing -- the inbox, the visible threads, a
thread's messages, a job's deliveries and its path, the address book,
the changes feed -- takes `limit` (1..100, default 20) and `cursor`
(the previous page's `next_cursor`, opaque) and answers
`{"items": [...], "next_cursor": "<opaque>" | null}`; the inbox adds its
`unread` badge beside them, and the changes feed's `next_cursor` is
never `null` (section 9). A `limit` outside 1..100 is **refused**
(422), not clamped, and so is a malformed cursor -- anything comms did
not hand out: a cursor of another listing, one whose time lost its
zone, one whose number is past the 64-bit range. The refusal names
the cursor, never its value.

**A query key given twice is refused**, on every route: 422
`validation`, naming the key. `?limit=5&limit=500` is not read as its
last value -- no route takes a list in its query, so a repeated key is
never meaningful. Build the query from a mapping, one value per key.

**Repeating a call.** A call that creates takes a required
`Idempotency-Key` header (1..200 characters):
`POST /api/v1/threads` and `POST /api/v1/threads/{id}/messages`. The
same key with the same request -- method, path with its query, body
bytes -- answers with the SAME thread or message in its current state,
and pings nobody again; the same key with another request is a 409
`conflict`. This holds when two requests with one key race as well: the
one that loses the insert answers as the creating request (`created:
true`, the same thread) or, with another body, the 409. Every other mutating call is safe to repeat by
construction, so it takes no key:

| call | why a repeat is safe |
|---|---|
| `PUT /recipients/{id}` | a versioned snapshot: the version is its key |
| `DELETE /recipients/{id}` | forgetting twice is forgetting once |
| `POST /threads/{id}/claim` | answers "is it yours now": `claimed: true` for the operator it belongs to -- even after the roster has dropped them since; a user thread is never claimed (403) --, 409 for anyone else |
| `POST /threads/{id}/assign` | answers "whose is it now": a thread already with that assignee is returned as it is |
| `POST /threads/{id}/release` | a thread already in the pool is returned as it is |
| `DELETE /threads/{id}` | a thread that is not there -- never was, or already deleted -- is answered as one deleted: 204 |
| `POST /threads/{id}/status` | sets a value; the same status is a no-op |
| `POST /threads/{id}/retag` | sets values; a repeat finds the thread already moved and back in the pool |
| `POST /threads/{id}/read` | the pointer only moves forward |
| `POST /sections` | create-or-find by key |
| `POST /recipients/{id}/inbox/{delivery_id}/read`, `POST /recipients/{id}/inbox/read-all` | set a value |
| `PATCH /recipients/{id}/preferences` | sets values |

`POST /threads/unread-counts` is a read that takes a body.

**Retag reads the subject by presence.** `POST /threads/{id}/retag`
takes `operator`, `section` and, optionally, the pair `subject_type` /
`subject_id`:

| the pair in the body | the thread's subject |
|---|---|
| both absent | kept -- the thread only moves to the section |
| both present, both `null` | cleared |
| both present, both set | set to them |
| one absent, or one `null` and one set | 422 `validation` -- half a reference names nothing |

In every form the thread returns to the section's pool (the assignee is
reset). A retag that would give the thread what another thread of the
same client in that section already has -- the same subject, or, for a
DM, the same absence of one -- is refused: threads are never merged.

**The recipient snapshot has a version.** Both write paths -- `PUT
/api/v1/recipients/{id}` and the `user_upserted` event -- carry
`version`, an integer the product increases with every change of the
person (a counter or an updated-at in milliseconds). comms applies a
snapshot only when its version is higher than the stored one: an event
that arrives late cannot roll the address book back. The stored version
with other content is a conflict. "No value" is an explicit `null` for
`telegram_id`, `email`, `locale` and `timezone` -- a blank string or a
telegram id of 0 is refused on both paths. Both paths take the bounds
of the `user_upserted` table (section 7): past one, `PUT` answers 422
`validation` naming the field. A `timezone` that opens no zone is
stored as sent on both paths, as that table says. Both paths carry
`roles` too, by that table's rule: the one field a snapshot may leave out,
and leaving it out is no role.

**Deleting a person.** `DELETE /api/v1/recipients/{id}` with
`{"version": N}`, or the `user_deleted` event `{v, recipient_id,
version}`. comms forgets every way to reach them -- chat, address,
language, time zone, schedule, groups, mutes, sections, read pointers --
and closes their waiting deliveries as `recipient_inactive`. The row
stays as a tombstone with the id alone, because the threads and messages
they were part of stay: a conversation belongs to both sides, and what
happens to message bodies -- and to their variants (section 12) -- is
the product's decision. That decision is a thread at a time: deleting a
thread (section 14) removes every message in it, whoever wrote it. A deletion is
final -- a person who returns gets a new id in the product. A
recipient deactivated or deleted after a job was resolved is not sent
to either: their delivery ends `recipient_inactive`, which is neither a
failure nor a mute.

**A group is read when the job is delivered.** A notification to a
group reaches the members the group has when the job is resolved, at
delivery time -- not when it was sent. A `group_changed` that arrives
later is not seen by that job, in either direction: a member added
after resolve does not receive it, a member removed after resolve
still does. Send the membership before the job when the order matters.

### Channel health

A channel's `state` says what a deploy has -- the channel is on and its
keys are set -- and that is not the same as working: at one install it
said `email: live` while every letter died on a provider `401`. The
second answer is what each channel answered over a recent window:

    GET /api/v1/channels/health?window_minutes=60

`window_minutes` is 1..1440, default 60; outside that range it is
**refused** (422 `validation`), not clamped. The window is measured by
comms' database clock and closed at both ends. Behind the service token
like every `/api/v1` route.

```json
{
  "window": {"minutes": 60, "from": "2026-10-03T11:00:00+00:00", "to": "2026-10-03T12:00:00+00:00"},
  "channels": {
    "email": {
      "state": "live",
      "answers": 12,
      "by_outcome": {"accepted": 0, "refused": 12, "rate_limited": 0, "transient": 0, "timeout": 0, "error": 0},
      "refused_by_class": {"configuration": 12, "message_rejected": 0},
      "configuration_share": 1.0
    }
  }
}
```

Every channel of the service is listed (`in_app`, `telegram`, `email`,
`push`, `llm`), each with every key, zeros included -- an absent key never
means zero.

| field | meaning |
|---|---|
| `state` | what the deploy has: `live` -- the channel is on (section 3a); `not_configured` -- it is off on this instance; `not_implemented` -- comms has no such channel |
| `answers` | every answer the channel gave in the window -- one per call, so the retries of one letter count once each |
| `by_outcome` | the answers by what the channel said: took it, refused it, asked to wait (429), failed transiently, did not answer in time, or comms itself failed around the call |
| `refused_by_class` | the refusals by class: `configuration` -- the channel is dead on this deploy, fix the deploy; `message_rejected` -- this letter will not arrive, others go |
| `configuration_share` | refusals of class `configuration` / `answers` -- the headline figure. **`null` when there were no answers**: nothing happened, which is neither healthy nor dead |

`live` with a `configuration_share` near 1 is the case this exists for:
the keys are there and the provider refuses them -- fix the deploy.
Suppressed recipients and scheduled waits are not channel answers and
are not counted. Nor is a recipient without an address in the channel:
comms finds that before it calls the channel, so the channel is never
called, and that says nothing about the channel -- fix the sync. Such a
delivery is still failed with `no_address` (`delivery_item` and the
path, section 8); only this count leaves it out. Answers are counted
from comms' own transition record; nothing is stored as "health", and
comms acts on none of it.

### Lane depth

How many jobs wait in each lane right now -- the backlog of a lane no
worker takes grows here and nowhere else:

    GET /api/v1/lanes/depth

Behind the service token like every `/api/v1` route; read only, one
snapshot.

```json
{
  "lanes": {
    "interactive": {"ready": 0, "waiting": 0, "oldest_ready_seconds": null},
    "critical": {"ready": 0, "waiting": 0, "oldest_ready_seconds": null},
    "normal": {"ready": 3, "waiting": 12, "oldest_ready_seconds": 4.2},
    "bulk": {"ready": 250, "waiting": 0, "oldest_ready_seconds": 812.5}
  }
}
```

Every lane is listed, each with every key, zeros included -- an absent
key never means zero.

| field | meaning |
|---|---|
| `ready` | jobs the lane's next pass would take now -- the lane's own selection, its batch size aside |
| `waiting` | jobs still under way but not ready yet: scheduled for later, waiting out a retry, behind a pipeline failure's backoff |
| `oldest_ready_seconds` | how long the oldest ready job has been due; **`null` when none is ready** |

A job past its expiry that comms has not closed yet is in neither: it
will be closed, not delivered. The counts are read from the jobs at the
moment of the request; nothing is stored as "depth".

### Reconciling the address book

The book is synced eventually: an event that is lost or dropped (comms
could not take it, section 7) leaves comms' copy behind the product's,
silently. To compare, page
through what comms has recorded:

    GET /api/v1/recipients?limit=100&cursor=<next_cursor>

```json
{
  "items": [
    {"recipient_id": "8d0f6c1e-2b7a-4f0e-9a51-3c2d1e0f4b6a", "version": 1712345678901, "active": true, "deleted": false}
  ],
  "next_cursor": null
}
```

| field | meaning |
|---|---|
| `recipient_id` | the product's user id |
| `version` | the version of the snapshot comms holds; `0` -- written before snapshots had versions |
| `active` | as the snapshot set it; `false` for a deleted person |
| `deleted` | the person was forgotten: the row is a tombstone, nothing reaches them |

No address is listed, for anyone: comms refuses an equal version with
other content, so an equal version IS an equal snapshot -- compare
versions. Every recipient comms ever heard of is listed, tombstones
included. The order is oldest first, so a recipient created while you
page is reached on a later page -- unless its write was already under
way when you read the page before; a row that changes after its page
was read shows its old state. Either way the next pass sees it:
reconcile periodically, not once.

**The product decides; comms changes nothing on this read.** A version
behind yours: send the snapshot again (`PUT /recipients/{id}`). A person
missing: send them. A person you deleted who is not `deleted` here: send
the deletion. A tombstone you still have: that person cannot be revived
-- they need a new id. Group memberships and section rosters are not in
this listing.

### What comms takes on trust

comms checks ONE thing: the service token (`Authorization: Bearer`).
Every actor a request names -- `participant`, `operator`, `sender`,
`is_supervisor` -- is taken on trust. **Deriving them from the signed-in
user is the product proxy's job**: a proxy that forwards an actor from
its client lets a user read or write someone else's conversation, and
the defect is the proxy's. comms enforces what a role in a thread
allows (a participant posts in their thread, an operator in the threads
their section serves) -- never who the caller really is. This is the
one frozen part of the protocol; it is written down here, and
`app/api/deps.py` points at this paragraph.

## 6. Preferences

One object per recipient for a settings screen: the category toggles,
the channel toggles, the delivery schedule and the recipient's time
zone. Two routes,
`GET` and `PATCH` on `/api/v1/recipients/{recipient_id}/preferences`;
errors and trust are the protocol's (section 5). This section is the
whole contract -- `app/api/prefs.py` points here.

**The schedule is a list of ALLOWED periods.** A period says when comms
MAY deliver, not when it must stay quiet -- for every type except one
that declares `recipient_schedule: bypass` (section 3), which goes at
any hour. One period covers one day and
never crosses midnight: an evening allowance that runs into the night
is two periods, one per day. A screen built as "quiet hours" must
convert to this form before it writes -- sending its quiet window as-is
would store the opposite of what the person chose.

`GET` answers:

```json
{
  "categories": {"billing": true, "reminders": false},
  "channels": {"email": true, "telegram": false},
  "schedule": [
    {"day": "mon", "from": "09:00", "to": "21:00"},
    {"day": "sat", "from": "10:00", "to": "24:00"}
  ],
  "timezone": "Europe/Berlin"
}
```

- `categories` -- one key per category the loaded profile declares,
  alphabetical; `true` = enabled (not muted).
- `channels` -- one key per outside channel of comms, `email` and
  `telegram`, alphabetical, whether this deploy has the channel on or
  not; `true` = on, the default. `false` = the person switched it off:
  comms sends them nothing through it. A type with `delivery: every`
  (section 3) leaves that channel out for them; a type with
  `delivery: first_with_address` passes it over as if they had no
  address there. A person with every outside channel of a type switched
  off gets the inbox alone, when the type lists `in_app`, or nothing --
  and no `no_address`: their choice is no gap in your address book. The
  inbox, `in_app`, is no outside channel and cannot be switched off. A
  switch-off reaches a delivery that is still waiting too: it is not
  sent (`suppressed`, section 8), and it does not move to another
  channel. The letter of a sign-in by a code sent by e-mail goes to the
  address it was asked for, whatever the person with that address
  switched off.
- `schedule` -- the periods, or `null`: no schedule, deliver at any hour.
- `timezone` -- read-only, the product's own snapshot field; periods are
  read in this zone (the deploy default when `null`).
- `404` for a recipient comms has never been sent.

`PATCH` takes any of the three writable parts and answers with the full
`GET` form -- writing then reading is a fixed point:

```json
{
  "categories": {"reminders": true},
  "channels": {"telegram": true},
  "schedule": [{"day": "tue", "from": "08:30", "to": "12:00"}]
}
```

- `categories` -- PARTIAL: only the listed toggles change. An unknown
  category is a 422, and the whole PATCH is one transaction.
- `channels` -- PARTIAL, the same way. `in_app`, or a name that is no
  outside channel of comms, is a 422 `validation`, and nothing of the
  PATCH is written.
- `schedule` -- FULL REPLACE when present; `null` clears it; omitted,
  it is left untouched.
- An unknown key -- `timezone` included -- is a 422, never ignored.
- A PATCH that writes anything -- a toggle, a schedule, `null` -- for a
  recipient you deleted (`user_deleted`, `DELETE /recipients/{id}`) is a
  409 `recipient_deleted`, and nothing is written: a deleted person has
  no preferences. A deletion that lands while a PATCH is in flight
  waits for it and then forgets what it wrote.

A period:

| field | form | rule |
|---|---|---|
| `day` | `mon` `tue` `wed` `thu` `fri` `sat` `sun` | one day per period |
| `from` | `HH:MM`, `00:00`..`23:59` | the start |
| `to` | `HH:MM`, up to `24:00` | after `from` on the same day; `24:00` = end of the day |

`HH:MM` is exact: two digits `0`-`9`, a colon, two digits -- nothing
before or after it (`"09:00\n"`, `"09:00 "` are refused) and no other
script's digits; hour 24 only as `24:00`, only in `to`. Anything else
is a 422 `validation` naming `from` or `to`.

A list is refused (422) when it is empty -- send `null` to clear --
or when two periods of one day overlap or touch: one stretch is one
period.

## 7. The event protocol

Everything a product sends into the comms stream. This section is the
contract; the schema comments in `app/transport/events.py` follow it.

The stream `comms:events` is comms' to empty: your outbox writes into
it and never trims it. comms deletes each event once it is done with it
("How long comms keeps things"); a trim of yours -- `XTRIM`, a `MAXLEN`
on your `XADD` -- could take an event comms has not read yet, and that
event is lost.

### The frame

One stream entry is `{event, data}` and, optionally, `request_id`:
`event` names the kind, `data` is a UTF-8 JSON document. The event
never changes; everything evolves inside `data`, which always carries
an integer `v` (supported: `1`).

`request_id` is the `X-Request-ID` of the request that wrote the event
(section 5, protocol 9.6), of the form `[A-Za-z0-9._-]{1,128}`. Every
log line comms writes while it processes the entry names it; one that
is absent or of another form -- not UTF-8 either -- is replaced by an id
comms mints, and the event is processed as it would be without the
field: an event is never refused, and never dropped, because of
its `request_id`.
The field set of every event is **closed** -- `notification_request`,
`reminder_cancel`, `user_upserted`, `user_deleted`, `group_changed` and
`section_membership_changed`: an unknown field refuses the event, naming
the field -- a producer still sending a field comms no longer
takes learns it at once instead of believing it chose something.

Delivery is at-least-once. comms acknowledges an entry after it has
been processed, so any event may arrive more than once; the rules
below make every replay harmless.

**Every range `a..b` and every "at most N" in the tables of this
section is a bound comms checks** -- a length in characters, unless the
row names bytes, days or items; a range includes both ends. A value
past one is the producer's error: a `notification_request` is rejected
under its key, naming the field, and every other event is dropped (see
**What "dropped" is** below) -- never held.

### `notification_request` -- a job

A job is an **envelope** comms reads, plus a **letter** it carries and
never interprets.

| field | | envelope / letter | rule |
|---|---|---|---|
| `v` | required | frame | `1` |
| `idempotency_key` | required | envelope | string, 1..200 -- names the request (see below) |
| `type` | required | envelope | string, 1..50, declared by the profile; the profile routes it to its channels |
| `target_type` | by type | envelope | `user` \| `group` \| `all` \| `address` -- required for a type delivered to people, refused for an llm type (section 11); `address` only for a type that declares `address_target` (section 3) |
| `target_value` | by type | envelope | a recipient uuid, a group key (1..100), `*`, or one email address, matching `target_type`; at most 200 characters in any form but the address, which takes up to 320 by the strict rule of an address -- exactly one `@` with a name before it and a domain after it, the domain of labels joined by dots none of them empty, no space or other whitespace, no character that does not print, none of `<` `>` `(` `)` `"` `\` `:` `,` `;` `[` `]`; forms RFC 5321 allows -- a quoted name, a domain as an IP literal in brackets -- are refused by decision, so that the letter goes where it is read to go (the same rule as the sign-in's `address`, `POST /api/v1/login/email/start`) -- a uuid is kept and compared as sent, never rewritten; the address is not kept in the job (section 3, `address_target`); with `target_type` or not at all |
| `language` | optional | envelope | one of the instance's `LANGUAGES`, the language of a letter to an address -- only with `target_type: address`, refused with any other; without it, the default language |
| `scheduled_at` | optional | envelope | ISO 8601 with a zone -- "not before"; at most 3650 days ahead of the intake, refused under the key past that |
| `expiry_at` | optional | envelope | ISO 8601 with a zone; in the future and after `scheduled_at`; wins over the profile's `expires_after` |
| `correlation` | optional | envelope | string, 1..200 -- the product's own reference, stored untouched (see below) |
| `title` | by type | letter | 1..500 -- the stored fallback; templates override it at delivery. Required for a type delivered to people unless its templates give it in every channel of the type and the request has no `email` block (section 3), refused for an llm type |
| `body` | by type | letter | 1..5000; as `title` |
| `action_data` | optional | letter | a JSON object: `action` (the deep-link intent), `params` (scalar deep-link parameters; one whose value is `null` is no parameter -- the telegram link is built as if it were absent), every other key a scalar template variable; the one value of a link for every channel that links -- the telegram deep link and, with `email_open` on, the email's `{open_link}` (§3a);  at most 65536 bytes as compact UTF-8 JSON, the whole object; refused for an llm type |
| `llm` | by type | letter | the model's letter (section 11) -- required for an llm type, refused for any other |
| `email` | optional | letter | your own email, sent as it is (section 3a, "Your own email"): an object of `subject` (1..500, one line: no `\r` or `\n`), `text` (1..64000) and an optional `html` (1..256000, or absent, or `null`); none of them blank (only whitespace); no other key; `null` is no block. Only for a type with `email` among its channels -- refused for any other, an llm type included, and with `target_type: address`. One block per job: every recipient of the job gets the same email |
| `content_html` | optional | letter | the HTML of the letter's content, sent in the brand's frame (section 3b): a string, at most 100000 bytes in UTF-8, no `<script>`, `<iframe>` or `<form>`; `null` is none. Only for a type with `email` among its channels, with the frame installed, without `email`, not with `target_type: address` |
| `llm_audio` | optional | envelope | the signed link to the letter's audio body, and its format (section 11) -- an llm type only |

There is no channel and no priority on a request. The channel is the
profile's (section 3a). Which of the fields marked "by type" a request
carries is its type's: a type delivered to people takes the address and
`title` and `body`; an llm type (section 11) takes `llm` and none of
those -- either way the wrong set is rejected at intake, naming the
fields.

**`title` and `body` stay required with an `email` block.** They are the
letter of the type's other channels (the inbox, `in_app`); the email
does not use them.

**A string the database cannot store -- a NUL character (`\u0000`) or
a lone surrogate (`\ud800` and its kin, which have no UTF-8) -- in any
event is rejected at intake**, wherever it sits: a field, a value
inside `action_data`, `llm` or `email`, an item of a list, a key of an
object, a field's name. A `notification_request` is rejected under its
key, naming the field and never the value. In the `idempotency_key`
itself it makes the key unreadable: there is nothing to record the
rejection under, and the request is dropped. Every other event
(`user_upserted`, `user_deleted`, `group_changed`,
`section_membership_changed`, `reminder_cancel`) is dropped at once --
the event is malformed, not failing.

**The same holds for every value of that class -- one comms cannot
store -- and for data nested too deep.** A number that is no JSON
number comms can store -- `NaN`, `Infinity`, `-Infinity` (some JSON
writers emit them), a literal past the float range (`1e309`), an
integer of more than 4300 digits -- is rejected naming the field; so
is `data` nested deeper than 64 levels (the `data` object itself the
first), and a `scheduled_at` or `expiry_at` that lies, in UTC, before
the year 1 or after 9999 (the year 1 at `+01:00`, say). A request
refused for what it holds is rejected under its key whenever the key
can be read. Data that cannot be read at all -- broken JSON, a nesting
past what the reader can follow -- leaves no key, and the request is
dropped. A request whose key can be read but whose handling failed in
comms -- transient failures past the retries while the database
answers, or an error no retry mends -- is not dropped: comms holds it
and handles it again until it is taken, in its order (see "Ordering
the producer relies on"); meanwhile a read by the key finds no job.

**The size of an entry.** An entry whose `data` is larger than 4194304
bytes (4 MiB) is refused for its size before any of it is read, and is
dropped; the line of the drop names its size and fingerprint, not its
data.
The number sits above the largest entry the field limits of this
section allow (an email job at its limits, about 1.3 MB in UTF-8).

**What intake answers.** A request is decided the moment it is read:

- **accepted** -- a new job under its key;
- **duplicate** -- the same key with the same bytes: the existing job, nothing new;
- **conflict** -- the same key with other bytes: recorded under the key, the existing job untouched;
- **rejected at intake** -- the key is readable but the request cannot be accepted (an undeclared type, a malformed address, an expiry already past, an unknown field): recorded under the key; the key is **not** taken, so a corrected request with the same key is accepted.

A request whose key cannot be read at all -- a field of the entry that
is not UTF-8 included -- is dropped: there is nothing to record the
rejection under.

**What "dropped" is.** An entry comms cannot take and cannot record
under a key is acknowledged and kept nowhere -- no stream, no row, no
replay -- and leaves one line in comms' log, `event_dropped`: the
event's kind (one of the six above, or `unknown`), the stage
(`parse`, `handle`, or `retries` for a person comms was never told
about), the class and place of the refusal in comms' code -- never its
text, nor any value of the entry -- and the SHA-256 of the `data` bytes
as sent (`data_fingerprint`, the digest a rejection at intake records)
with their length (`data_bytes`); find the event in your outbox by it.
A dropped entry is your producer's to fix: once it is, your outbox
sends the event again.

### The idempotency key names the request, not its subject

The key answers one question: **is this the same request again?** The
same key is the same job, for as long as comms keeps the job.

- A retry of the same request carries the same key -- that is what
  makes a replay harmless.
- A new intention is a new request and carries a new key, even when it
  concerns the same subject. Sending again after a cancellation, or
  scheduling again after a change of time, is a new request.
- A job that finished, expired or was cancelled **keeps its key**. The
  key is released only when the job itself is removed by retention
  (see "How long comms keeps things"). A key is never reused while its
  job exists: releasing it on cancellation would make "the same key"
  mean different things depending on the job's state.

How a product derives its keys from its own facts is the product's
decision. comms only compares them.

### `correlation` is opaque and compared by equality

`correlation` is how a product later finds its jobs again -- today, to
cancel them. comms stores it as given and matches it by **exact
equality** of the whole string. It never parses it, matches a prefix or
a part, or reads the letter to find a job. One job carries one
correlation; what it means is the product's.

### `reminder_cancel` -- cancel jobs by correlation

| field | | rule |
|---|---|---|
| `v` | required | `1` |
| `types` | required | a list of 1..1000 type keys, repeats counted; each a string of 1..200 |
| `correlation` | required | string, 1..200 -- equal to the `correlation` the jobs were sent with |
| `target_type` | optional | with `target_value`, both or neither; the same forms as in `notification_request` but `address` -- a job to an address keeps no address to match |
| `target_value` | optional | with `target_type`, both or neither; the same forms and bounds as in `notification_request` |

Every job of one of `types` with that exact `correlation` (and that
target, when given) that has not reached an outcome is closed with the
outcome **cancelled**; its waiting deliveries are cancelled too, what
was already sent stays sent. A cancel that matches nothing is a
zero-row update, not an error, so a replay is harmless. A job being
delivered at that moment is cancelled after the attempt finishes.

### `user_upserted` -- the address book

comms keeps the product's recipients as **snapshots**. Every field but
`roles` is required; "no value" is an explicit `null`, never an empty
string and never a telegram id of `0`.

| field | rule |
|---|---|
| `v` | `1` |
| `recipient_id` | the product's user uuid |
| `version` | integer 1..9223372036854775807, monotonic per user |
| `telegram_id` | integer -9223372036854775808..9223372036854775807, non-zero, or `null` |
| `email` | non-blank string, 1..320, or `null` |
| `locale` | a language code, 1..8 -- two or three lower-case letters, the form of `LANGUAGES` (`ru`, never `ru-RU` or `RU`) -- or `null`; another form refuses the snapshot, naming the field and never its value. A code that is not one of the instance's `LANGUAGES` is kept as sent and gets the default language's texts |
| `timezone` | IANA zone name, 1..64, or `null`; a name that opens no zone -- unknown, or a directory of the zone database such as `America` -- is stored as sent and said in comms' log, and the person's schedule is then read in the deploy's default zone |
| `active` | boolean |
| `roles` | the person's roles of the AI clients' door: a list of at most 16 names of roles of the profile's `oauth`, each 1..64 lower-case letters, digits and `_ . : -`, each once; absent or `[]` is no role, and the snapshot replaces the roles stored before. A role the profile does not declare is stored as sent and gives no right, said in comms' log |

### `user_deleted` -- forgetting

comms forgets how to reach the person and keeps only an id-bearing
tombstone.

| field | rule |
|---|---|
| `v` | `1` |
| `recipient_id` | the product's user uuid |
| `version` | integer 1..9223372036854775807, in the same order as `user_upserted` |

**The version orders the snapshots.** Older than the stored version --
refused as stale; equal with the same bytes -- a replay; equal with
other bytes -- a conflict; newer -- applied. The same rule orders a
deletion against snapshots, and a snapshot after a deletion is refused
at any version. The synchronous `PUT` / `DELETE
/api/v1/recipients/{id}` follow the same rule (section 5).

**Send a snapshot on every change**, not only on creation: a change of
language, zone or address, a deactivation, a block. comms re-checks
`active` right before a send -- against the snapshot it holds.

An event refused as stale is acknowledged and logged with its class;
it has no key to be recorded under.

**Forgetting does not reach a model's jobs.** A job of an llm type
(section 11) has no addressee -- its delivery's `recipient_id` is
`null` (section 8) -- so forgetting a person leaves it as it is, even
when its letter carries that person's words. Its letter, and the link
to its audio body, are deleted at the job's outcome; its answer lives
the type's `answer_keep` (see "How long comms keeps things"). A
person's words you may have to forget sooner than that belong in no
letter.

### `group_changed` -- membership

| field | rule |
|---|---|
| `v` | `1` |
| `group_key` | string, 1..100, opaque to comms |
| `recipient_id` | the product's user uuid; `user_upserted` comes first |
| `member` | `true` ensures the membership, `false` removes it |

Idempotent both ways. A group is read when the job is delivered
(section 5), so a membership that arrives later is not seen by a job
already delivered.

### `section_membership_changed` -- who serves a section

| field | rule |
|---|---|
| `v` | `1` |
| `section_key` | string, 1..100 -- the section, created if comms has not seen it |
| `section_label` | string, 1..200 -- used only when the section is created; an existing section keeps its label |
| `operator_id` | the operator's user uuid; `user_upserted` comes first |
| `member` | `true` adds the operator to the section, `false` removes them |

Idempotent both ways. The first `member: true` declares the section's
roster, for good: from then on only its members serve it, and once you
remove them all nobody does ("Serves the section", section 14). A
`member: false` for somebody who was never on the roster declares
nothing. The section may arrive before any thread is
opened in it: operators are hired before anybody writes in. An operator
comms has not been told about yet is retried, the same lag
`group_changed` has.

### Ordering the producer relies on

**comms' own database down does not lose your event.** When it does not
answer at all, comms waits -- without a limit, the delay growing to 30 s
-- and processes the event once it is back. When it does answer and one
event keeps meeting a transient failure past a short bounded series of
retries -- or its handling fails in comms in any other way -- comms
holds the event: it is handled again at every pass over comms' pending
entries, about once a minute, until it is taken. **The order that
matters is kept**: a later event is not applied before the held one
when the two share a subject and one of them changes it. A sync event
changes its person (the `recipient_id`, the `operator_id` of a
section's roster), a `reminder_cancel` its `correlation`, a
`notification_request` its `idempotency_key`; a request reads its
`correlation` and the person it is addressed to. So a held sync event
keeps that person's later sync events and the requests to them behind
it; a held `reminder_cancel` keeps the later requests under its
`correlation`; a held request keeps its person's later sync events,
the later `reminder_cancel` of its `correlation` and the later requests
under its key. What waits behind goes after it, in its order. Two
requests to one person, or under one `correlation`, need no order
between them and do not wait for each other; events about everyone
else are not held.

- `user_upserted` for a new user precedes `group_changed` for them; a
  momentary inversion is retried by comms with a bounded backoff, a
  persistent one is dropped (comms was never told about that person).
- Sync events are safe to replay any number of times.
- `notification_request` replays collapse on the key.

## 8. Reading a job by its key

The product's last link when it asks "what became of it": its own
record -> its idempotency key -> the job in comms -> the steps.
Reading is the source of truth; nothing a later push says replaces it.

    GET /api/v1/notifications/by-key?key=<key>              the summary
    GET /api/v1/notifications/by-key/deliveries?key=<key>   a page
    GET /api/v1/notifications/by-key/path?key=<key>         a page

**The key is a query parameter, percent-encoded.** Any key the product
sent (1..200 characters, any characters) is read back by its exact
value. Encode it the standard way -- `/`, `?`, `%`, `#`, `&`, spaces and
non-ASCII all survive. One trap: a `+` sent **unencoded** reads as a
space; encode it as `%2B` (every standard query encoder does).

**Answers.** The same service token as every route (401 without it).
`key` empty, missing, longer than 200 or holding a NUL (`%00`, which
no accepted key holds -- intake refuses it) -> 422 `validation`. The
deliveries and path pages take `limit` and `cursor` like every listing
(section 5); a cursor from one listing is refused by the other (422).

- **404 `not_found`** -- the key answers nothing: comms never received
  it, **or** the job and its records outlived retention ("How long
  comms keeps things"). The two are not told apart. Before you look
  inside comms, look at your own outbox and relay: a 404 within the
  retention window means the request never arrived.
- **200, `job: null`** -- the request was **not accepted**: `intake`
  says why (rejected at intake, with the reason). The job was never
  taken; the responsibility is the product's.
- **200 with a `job`** -- accepted: comms owns it, and the job, its
  deliveries and its path say where it is.

The deliveries and path pages answer 404 when the key has no accepted
job (only intake outcomes, or nothing).

**What is never in an answer: the letter.** No title, body, action data,
template variables, no llm letter; no text of an exception of comms' own
(only its class and place, in `error`). A provider's own answer is in
the path, sanitized; once its recipient is forgotten it is `null`. The
one body a read carries is a MODEL'S answer to an llm job (`answer`,
below) -- the answer, never the letter it answered.

**A replay is not shown.** Sending the same bytes under the same key
again changes nothing and records nothing: the read shows the accepted
job, not a "duplicate". A conflict (the same key, other bytes) is
shown, in `intake`.

**The path starts with the journal.** Jobs accepted before the journal
existed (comms before migration 0017) have a partial or an empty
path; their summary and deliveries are whole.

**Adding a field is not a break.** Clients ignore fields they do not
know. Phase 5 added the model's answer to `job` that way -- the object
`answer` (the body, a snapshot of who answered, the letter's hash) --
without changing any field that was there.

### `summary` -- `GET .../by-key`

| field | value |
|---|---|
| `idempotency_key` | the key, as read |
| `intake` | every request under the key that was not accepted, oldest first (`intake_item`); `[]` when none |
| `job` | the accepted job (`job`), or `null` |

### `intake_item`

| field | value |
|---|---|
| `outcome` | `rejected_at_intake` -- the envelope could not be accepted; `conflict` -- the key is taken by an accepted job with other bytes |
| `reason` | for a human, redacted; the class is `outcome` |
| `received_at` | when it arrived |
| `notification_id` | the accepted job a conflict collided with; `null` for a rejection, and for a conflict whose job is past retention |

### `job`

| field | value |
|---|---|
| `id` | the job's id |
| `type` | the request type |
| `category` | the category it was gated by, or `null` |
| `target_type` | `user`, `group`, `all`, `address`; `null` for an llm job (it has no audience) |
| `target_value` | the address as sent; for `address`, never an address: empty for your letter to an address (the job keeps none, section 3), a keyed fingerprint of the address for the letter of a sign-in by code (section 16a) -- both comms' own values, nothing to compare; `null` for an llm job |
| `correlation` | as sent, untouched, or `null` |
| `status` | `pending`, `processing`; or the outcome: `sent`, `partial_sent`, `failed`, `no_recipients`, `suppressed`, `expired`, `cancelled` |
| `created_at` | when it was accepted |
| `scheduled_at` | when it becomes deliverable |
| `expiry_at` | when it expires, or `null` |
| `pipeline` | the pipeline's own failures (`pipeline`) |
| `deliveries` | the deliveries counted by channel and status (`delivery_count`); `[]` before resolve |
| `answer` | the model's answer of an llm job (`answer`); `null` for a job delivered to people |

### `answer`

The model's answer to an llm job (section 11). Read it on the push of the
job's outcome, within `keep_until`.

| field | value |
|---|---|
| `state` | `none` -- no answer: the job is active, or ended without one (its `status` says which); `kept` -- `body` is here; `purged` -- past `keep_until`, the body is gone, the rest stays |
| `letter_hash` | SHA-256 (hex) of the letter's canonical JSON (sorted keys, no spaces, UTF-8) -- which letter was asked; the letter itself is deleted at the outcome |
| `audio_hash` | SHA-256 (hex) of the audio body as fetched and sent (`llm_audio`), or `null` -- the body is part of the question; the link is not in the hash, a signature changes with every upload |
| `answered_by` | who answered (`answered_by`), or `null` when there is no answer |
| `answered_at` | when the answer came, or `null` |
| `keep_until` | until when the body is kept, or `null` |
| `body` | the provider's HTTP response body, as it came, as a string -- a chat completion the product parses itself; or `null` |

### `answered_by`

| field | value |
|---|---|
| `set` | the key set the call went through -- one of the type's `llm_sets` |
| `provider` | the provider as the response names it (a gateway's `provider` field), or `null` when it does not |
| `model` | the model as the response names it, or `null` -- never the requested one |

### `pipeline`

| field | value |
|---|---|
| `attempts` | failed pipeline attempts **in a row**; 0 when none. An attempt that succeeds ends the run: `attempts` goes back to 0, `step` and `error` to `null` -- every failure stays in the job's path (`by-key/path`). The ceiling (`3` by default) is of failures in a row: a long send in portions is not closed by a few failures spread over it. A transient failure of comms' own database (a deadlock, a lost connection, a restart) counts while that database answers; while it does not answer, nothing is counted or written |
| `step` | the step of the last failure of the current run: `lock`, `resolve`, `deliver`, `rollup`, `commit`; or `null` |
| `error` | the class and the place of the last failure of the current run, or `null` |
| `retry_at` | when the job is tried again after its last counted failure, or `null`; never with `attempts` 0 |

**A job STUCK at the ceiling.** A job whose `attempts` equal comms' ceiling
(`3` by default) while its `status` is not an
outcome is stuck: comms failed at the ceiling to close it. That is a
defect of comms, not of your request -- its `error` names the class and
the place, and comms says it once in its log. No worker takes it again.

### `delivery_count`

| field | value |
|---|---|
| `channel` | the channel |
| `status` | a delivery status (`delivery_item`) |
| `count` | how many |

### `delivery_item` -- `GET .../by-key/deliveries`

| field | value |
|---|---|
| `recipient_id` | the recipient, the product's id; `null` on the `llm` channel -- its delivery has no recipient |
| `channel` | the channel |
| `status` | `pending`, `sent`, `failed`, `suppressed`, `recipient_inactive`, `expired`, `cancelled` |
| `attempts` | channel attempts spent |
| `failure_class` | for a failed delivery: `configuration`, `message_rejected`, `no_address`, `transient_exhausted`, `pipeline`; else `null` |
| `wait_reason` | for a delivery that waits: `recipient_schedule`, `provider_rate_limit`, `transient_backoff`; else `null` |
| `next_retry_at` | until when it waits, or `null` |
| `sent_at` | when the channel took it, or `null` |
| `read_at` | when it was read (in-app), or `null` |
| `created_at` | when it was created (resolve) |

### `path_item` -- `GET .../by-key/path`

One row per transition, in order.

| field | value |
|---|---|
| `at` | when |
| `subject` | `job`, `delivery`, `channel` (what the channel answered -- or comms' own check before calling it: a recipient with no address there is a channel row without a call), `gate` (a recipient a mute dropped before a delivery existed) |
| `step` | `intake`, `lock`, `resolve`, `deliver`, `rollup`, `commit`, `expire`, `cancel`, `withdraw`, `ceiling` |
| `outcome` | the status after it; for `channel`: `accepted`, `refused`, `rate_limited`, `transient`, `timeout`, `error`; for `gate`: `suppressed` |
| `recipient_id` | for `delivery`, `channel`, `gate`; else `null` |
| `channel` | for `delivery`, `channel`; else `null` |
| `attempt` | the attempt number: on a `delivery` or `channel` row, the delivery's; on a `job` row, the job's pipeline failures in a row at that row -- a failure's row carries its number in its run, which starts again at 1 after an attempt that succeeded |
| `wait_reason` | a wait: the delivery's, or `pipeline_retry` for the job; else `null` |
| `wait_until` | until when, or `null` |
| `failure_class` | as on a delivery, or `null` |
| `category` | the category a mute gate decided by, or `null` -- on a `gate` row too, when the person's channel switch-offs (section 6) left them none of the job's channels |
| `error` | an exception of comms' own: class and place, never its text; or `null` |
| `provider_text` | the provider's answer, sanitized; `null` when it said nothing or its recipient was forgotten |
| `template_unresolved` | on a `channel` row with `accepted`: the template's paths that did not resolve in the letter the channel took, as the template writes them (`["paid_amount", "user[name]"]`), their placeholders in the letter; `null` when every field resolved, and on every other row |

**A transient failure of comms' database.** While comms' database
answers, such a failure -- a deadlock that keeps coming back, say -- is
a failure like any other: an attempt is counted, its row in the path
carries the step, the class and the place and `wait_until`, and at the
ceiling the job gets its outcome -- the ceiling of failures in a row
(`attempts` above). While the database does not answer, nothing can be
written: the job keeps its state, no attempt is counted, and comms
takes it again once the database is back.

## 9. What changed since a cursor

A push from comms (section 10) is a hint; the read by key (section 8)
is the truth.
A product that was down -- longer than the stream keeps its pushes, or
at all -- asks which of its jobs changed while it was not listening, and
reads each of them by its key.

    GET /api/v1/notifications/changes?limit=20&cursor=<next_cursor>

```json
{
  "items": [
    {"idempotency_key": "order-42:paid"}
  ],
  "next_cursor": "<opaque>"
}
```

| field | value |
|---|---|
| `idempotency_key` | the key of a job that changed after the cursor -- the key the product sent; read the job by it |

That is all an item says: no status, no channel, never the letter. What
changed is in the read.

**The cursor.** Opaque; send back the `next_cursor` of the last page,
and keep it where your own state is kept. **It is never `null`**: a page
with nothing new still answers with a cursor to continue from, and
`items: []` means "nothing newer than this, for now". **Without a
cursor** the feed starts at the beginning of what comms keeps (section
"How long comms keeps things") -- the first call of a new product, and
the call of one that lost its cursor. Starting over repeats keys you
have seen; reading a key twice is harmless.

**Repeats are bounded, losses are not allowed.** A key appears once on
a page. It appears again on a later page only when its job changed
again -- or when one job wrote more than one page's worth of steps at
once (a broadcast): then its key heads the following page too. Repeating
the same cursor answers the same items (the `next_cursor` differs only
in when it was read).

**The feed is late, not lossy.** A change shows up only once comms is
sure nothing written before it can still appear: the feed waits for
every transaction that was running when it was read. The longest
transaction in comms is a delivery attempt calling a channel, up to that
call's timeout -- so the feed can lag by that long, and by any longer
transaction open on comms' database. Nothing is skipped; the next read
brings it.

**A cursor older than the retention period is refused**: 410
`cursor_expired`. What changed after it may already be deleted, and
continuing would hide that. A product that polls never meets it -- every
read, an empty one too, refreshes the cursor. One that was down for
longer: read each key it still holds as unfinished by key (section 8),
then start the feed again without a cursor. With retention switched off
(0) a cursor never expires. One residue is not caught: a job older than
the retention period that changed after your cursor may be deleted
before you read it -- its read by key answers 404.

**Answers.** The same service token as every route (401 without it).
`limit` outside 1..100 -> 422 `validation`; a malformed cursor, one from
another listing, or one comms could not have issued (from the future)
-> 422 `validation`. The feed reads only.

**Recovering after downtime.**

    1. Keep the last next_cursor with your own state, after you have
       acted on its page -- never before.
    2. Start: read the feed from the kept cursor (none -> from the start).
    3. For each item: read the job by its key (section 8) and update
       your record from the read.
    4. Store the page's next_cursor; repeat from 2 until a page comes
       back with items: [].
    5. Keep polling at your own pace; a push (section 10), when it
       comes, only says "go read" sooner.
    6. 410 cursor_expired: read every key you hold as unfinished by key,
       then start again at 2 without a cursor.

Jobs only: a request refused at intake is not a job and is not in the
feed -- the read by key of your own key shows it (section 8).

## 10. The push stream

A push says "this job changed -- go read it". It is a hint: the read by
key (section 8) is the truth, and a product that never listens loses
nothing but speed -- it reads by key and by the changes feed (section
9). comms never calls the product: it writes pushes into its own redis
(the seams `COMMS_EVENTS_ADDRESS` and `COMMS_EVENTS_PASSWORD`, section
15), and the product listens, the way comms listens to the product's
events.

**The stream.** `comms:events:changes`. comms creates it with its first
push. It is capped at 100000 entries by default (approximate trimming):
the oldest pushes are dropped, never the jobs.

**An entry.** Plain stream fields, nothing else:

| field | value |
|---|---|
| `v` | the push format version, `1`; a listener that meets another value stops and reconciles by the changes feed (section 9) |
| `idempotency_key` | the key of a job that changed -- the key the product sent; read the job by it (section 8) |

That is all a push says: no status, no channel, never the letter. What
changed is in the read.

**What pushes** is declared per type in the profile, `push_on`, and
taken at intake: a job keeps the value its type had when it was
accepted.

| `push_on` | a push comes when |
|---|---|
| `outcome` | the job reaches its outcome -- any status other than `pending` and `processing` |
| `outcome_and_deferral` | the job reaches its outcome, and each time the job or one of its deliveries is put behind a timed wait: the recipient's schedule, the provider's rate limit, comms' own backoff after a transient failure, the pipeline's retry gate |
| `none` | never -- the default, for a type that does not declare it |

Accepted, queued and in flight are not pushed: that is noise, and the
read shows them. A delivery that ends while the job goes on is not
pushed either; the job's outcome is.

**After the commit, at least once, in any order.** A push is published
only once the change it announces has committed, so the read always
finds it. A push may come twice, and two pushes of one job may come in
either order: both lead to the same read of the current job, so a
listener needs no ordering and no deduplication. A burst of changes of
one job may come as one push.

**A push can be lost; a result cannot.** Pushes written while the
product was not listening stay in the stream until it is trimmed. A
listener that starts -- the first time or after any stop -- first reads
the changes feed from its kept cursor (section 9), then follows the
stream; that is the whole recovery, and it covers a trimmed stream too.

**A listener**, whole -- `redis` is an asyncio client on
`COMMS_EVENTS_ADDRESS` with `COMMS_EVENTS_PASSWORD`; `read_job` is your
read by key (section 8) and your
own update from it; `reconcile` is the recovery of section 9:

```python
STREAM = "comms:events:changes"
GROUP, NAME = "product", "listener-1"   # your group; a stable name


async def listen(redis, read_job, reconcile):
    try:
        await redis.xgroup_create(STREAM, GROUP, id="$", mkstream=True)
    except ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise
    await reconcile()                   # what changed while you were away
    start = "0"                         # your own unacked entries first
    while True:
        reply = await redis.xreadgroup(
            GROUP, NAME, {STREAM: start}, count=100, block=5000,
        )
        entries = reply[0][1] if reply else []
        if start == "0" and not entries:
            start = ">"                 # then the new ones
        for entry_id, fields in entries:
            if fields[b"v"] != b"1":
                raise RuntimeError("unknown push format: reconcile")
            await read_job(fields[b"idempotency_key"].decode())
            await redis.xack(STREAM, GROUP, entry_id)
```

Read, then acknowledge -- never the reverse: an entry acknowledged
before its read is lost if the listener dies in between.

## 11. The llm channel

comms carries a letter to a MODEL and brings its answer back -- the
same delivery as any other, to a different kind of addressee. Writing
the letter and reading the answer are the product's: comms never reads
either. A translation, a summary, a transcript: different letters, one
channel.

### The key sets

The models a deploy can reach are **named key sets** of the instance,
under its option `llm`; a type names the sets it goes through, in
order (`llm_sets`). A set name is lower-case words joined by dots
(`llm.text`), at most 64 characters. A set reaches either a gateway
that aggregates providers or the vendor itself. **A gateway set carries
the gateway's conditions in every request:** the gateway does not
silently fall back to another provider, and only providers that do not
collect the data are used. Zero data retention is not asked for.

**A call to one set may take up to 120 seconds by default.** A job's
call over its list may take that many times the number of its sets, and
35 s more when it fetches an audio body first. It is the channel's own
bound, not a lane's: the lanes' 30 s stay what they are for email and
telegram.

### The type -- for the product's profile

A type whose `channels` are exactly `[llm]` asks a model. `llm` goes
alone: with another channel in the same type the start is refused.
Its own fields -- `llm_sets` (required), `answer_keep` and
`max_audio_bytes` -- are in the type record table (section 3), with
their values and what they default to; they are refused on any other
type. `category`, `recipient_schedule` and `max_body_chars` concern a
person and are refused on an llm type. `lane`, `push_on`,
`expires_after`, `retry_max_attempts` and `retry_backoff_seconds` work
as for any type.

    support_reply_draft:
      channels: [llm]
      llm_sets: [llm.text, llm.text_direct]
      lane: interactive
      push_on: outcome
      answer_keep: 24h
      expires_after: 10m

**Where an llm type belongs: a lane that, on this box, carries no
types for people and has more than one job in work at once** (the table
under `lane`, section 3). A model writes for up to the bound above and
holds one of its lane's places all that time: as many model calls as
the lane has places hold the whole lane, and every job of a type for
people in it waits behind them. In `bulk`, with one place, llm jobs go
strictly one after another: a recording cut into ten pieces is ten
calls end to end. A profile that mixes the two kinds in one lane
starts, and the worker says so in one warning line, `lane_mixes_llm`,
naming the lane, its jobs in work at once (`jobs`) and both sets of
types.

### `llm` -- the letter

The request (section 7) carries no address, no `title`, `body` or
`action_data` -- only `llm`:

| field | value |
|---|---|
| `messages` | required: the chat messages, a non-empty list of objects, each with a non-empty `role` and a `content` (a string or a list of content parts); handed to the model as they came |
| `response_format` | optional: an object handed to the provider's structured output as it came (a JSON schema the answer is held to) |
| `params` | optional: the model's parameters (`temperature`, `max_tokens`, ...), handed over as they came |

`params` may not name what the transport writes: `messages`, `model`,
`models`, `provider`, `response_format`, `route`, `stream`,
`stream_options` -- the model is the key set's, the routing is the
gateway's, the schema is `response_format`; such a request is rejected
at intake. The letter is at most 200 000 characters of canonical JSON.
comms checks the letter's FORM only; what it says is never read, logged
or kept past the job's outcome -- its hash is. The job has no addressee,
so forgetting a person does not reach it (section 7, `user_deleted`).

### `llm_audio` -- an audio body by link

A recording does not travel in the envelope: megabytes of a person's
voice would sit in your outbox and in the stream. Keep
the body in your own object store and put a SIGNED link to it in the
envelope, beside the letter (never inside it -- comms does not read the
letter):

| field | value |
|---|---|
| `url` | a signed GET link to the object on the point of your store comms takes as `PRODUCT_STORAGE_ADDRESS` (below), path-style: `http://<PRODUCT_STORAGE_ADDRESS>/...`, no credentials or fragment, at most 4096 characters; comms fetches it as it is -- the same host and port, no proxy, no redirect followed |
| `format` | the audio format the model is told, 1..16 lower-case letters or digits (`wav`, `mp3`, ...) |

**Where the body goes.** comms fetches the body and appends ONE message
to the end of the letter's `messages`:
`{"role": "user", "content": [{"type": "input_audio", "input_audio": {"data": "<base64>", "format": "<format>"}}]}`.
Nothing in your messages is read or changed: write the prompt knowing
the audio comes last. The link never goes to the model -- the bytes do.

**The link is on your storage, and nowhere else.** comms takes the
point of your object store as the seam `PRODUCT_STORAGE_ADDRESS`
(section 15): `<host>:<port>`, no scheme, given by the machine from your
`provides`. A link is accepted only when it begins with exactly
`http://<PRODUCT_STORAGE_ADDRESS>/` -- sign it on that address, the one
the machine gives your own app for the same point. Anything else is
rejected at intake, the link named nowhere: `https`, another host or
port -- `comms-postgres`, `comms-redis`, `comms-app`, a metadata
address --, credentials, the host in another case or with a trailing
dot, a port left to its default, an IP for a name. A deploy without the
seam (empty) fetches nothing, and every request with `llm_audio` is
rejected at intake. All of it only with the llm channel on: with the
channel off the link is not checked, and the job is accepted and
ends in the outcome "channel unavailable" (section 3a). A link accepted
while the seam was one address is refused at the attempt -- failure
class `configuration`, the store not asked -- if a restart gave comms
another one since.

**Every attempt fetches the body again,** and comms keeps it only in the
attempt's memory -- never in its database or stream. So:

- **the link and the object must live at least as long as the job**
  (its `expiry_at`, or the type's `expires_after`, with its retries);
- the link is kept on the job until its outcome and deleted then, with
  the letter; it is in no answer, path, log line, error text or dead
  letter;
- deleting the recording after the outcome is yours.

| the store answers | the delivery |
|---|---|
| 200, within `max_audio_bytes` | the body is sent to the model (every set the call reaches) |
| 200, larger than `max_audio_bytes` (by its `Content-Length`, or counted while reading) | `failed`, `message_rejected` -- read no further, no model asked |
| 403 (an expired signature included), 404, any other 4xx, a redirect | `failed`, `message_rejected` -- no model asked |
| 408, 429, 5xx, no connection, no answer in 35 s | transient: retried by the type's rule, the body fetched again |

**A resend** is the same bytes under the same key -- the same link
included: nothing new is done. Another link under the same key is a
`conflict`, as for any field. Asking again with a fresh link is a new
key.

### What comes back

**Any answer the model gives is a delivered answer.** A refusal in
words, a filtered or a cut answer, an answer that does not fit the
schema asked for: the delivery is `sent`, the job's outcome `sent`, and
the body is in the read. Whether it is good is the product's to judge --
and to ask again with a new letter, under a new key.

**A failure is the transport's only,** and only then is the NEXT set of
the list asked, in the same call: the status of the response (401, 402,
403, 404 -- the set is wrong, except a 403 that declines the request on
a policy -- a moderation flag, a guardrail, a content filter, read from
the provider's `error.metadata` -- which is this request's; 429; 408,
409, 5xx), a failure the
provider puts inside a 200 (an `error` object), an answer that is not a
chat completion, an answer larger than 4194304 bytes (by its
`Content-Length`, or counted while reading -- read no further), no
answer in time. A request the provider refuses
(another 4xx) goes to the next set too. When every set failed:

| the sets | the delivery |
|---|---|
| every one asked to wait (429 with `Retry-After`) | waits the shortest of the waits, like any channel's rate limit |
| any failure a retry can fix | an attempt is spent; it is retried from the first set, by the type's retry rule; `transient_exhausted` at the end |
| none of those, and one refused the request | `failed`, `message_rejected` |
| every one refused on configuration | `failed`, `configuration` |

The path (section 8) shows what each set answered, by status and the
provider's error code -- never the provider's error message, which may
quote the request.

**The answer.** On the job's outcome (`push_on: outcome` pushes it),
read the job by its key: `answer.body` is the provider's response body,
`answer.answered_by` the set, provider and model that answered. The
body is kept for the type's `answer_keep` after it came -- read it again
as often as needed within it -- and then deleted (`state: purged`); who
answered and the letter's hash stay with the job, which general
retention deletes like any other.

## 12. A message in another language -- variants

Translation in a thread is **your** use of the llm channel (section
11): you decide who reads which language, you ask a model with your
prompt and your schema, you read its answer. **comms does not
translate, does not decide who needs a translation, and reads neither
the message nor the model's answer.** What it gives is a place for the
result -- a **variant** next to the message -- and the thread feed in
the reader's language, which says for every message the variant or why
there is none.

**The original is never changed.** A variant is a separate record; no
call edits or replaces the author's text. One mechanism for both
directions -- the client writing to an operator and back: what differs
is your type (its sets, its lane), not the record.

**A language** is an opaque token: 1..8 characters of `[A-Za-z0-9_-]`,
compared byte for byte -- `pt-BR` and `pt_br` are two languages to
comms. It never comes from the person's settings (`recipients.locale`
says what they want to read, not what they wrote): the language a
message is written in is the one **the model found**.

### Two records, both yours, both insert-only

Both take the `Idempotency-Key` header (section 5): the same key with
the same request answers with the same record; the same key with
another request is 409 `conflict`. Neither pings anyone. A message that
does not exist, or is not in that thread, is 404.

**`POST /api/v1/threads/{tid}/messages/{mid}/variant-requests`** --
write it when you queue the model: "a variant in this language was
asked for, by this job". It is how the feed can say `preparing`: the
link between your job and the message is yours, and comms is told it,
never guesses it from your keys.

| field | in the body | value |
|---|---|---|
| `locale` | required | the language asked for |
| `job_key` | required | the `Idempotency-Key` of your llm job (section 11); a key that names no llm job is 422 |

The answer carries `message_id`, `locale`, `job_key`, `created_at`.
Several requests for one language are fine -- after a failed job,
queue another and request again; the feed reads the latest. The same
job for the same language twice under another key is 409 `conflict`.

**A request is tied to the job its key named when it was written.**
Retention deletes a job ("How long comms keeps things") and frees its
key: a later job under the same key is another job, and it does **not**
change the request -- whose own job is gone, so it reads `impossible`.
Want the new job to count? Write a new request for it.

**`POST /api/v1/threads/{tid}/messages/{mid}/variants`** -- write it
when you have read the model's answer. One per language, **never
replaced**: a second variant in a language is 409 `conflict`.

| field | in the body | value |
|---|---|---|
| `locale` | required | the variant's language |
| `job_key` | required | the llm job that answered; one without an answer is 422 |
| `source_locale` | see the forms | the language the model found the message written in |
| `body` | see the forms | the text in `locale`: 1..5000 characters, not blank |
| `declined` | optional, `false` | `true`: you read the answer and write no variant |

Exactly one of three forms -- anything else is 422, naming what is
wrong:

- **the text**: `body`, and `source_locale` other than `locale`;
- **none is needed**: `source_locale` equal to `locale`, no `body` --
  the message is already in that language;
- **declined**: `declined: true`, no `body`; `source_locale` may be
  given, never equal to `locale`. The model answered and could not --
  in its words, which comms does not read: only you can say it.

The answer carries `message_id`, `locale`, `source_locale`, `body`,
`declined`, `job_key`, `answered_provider`, `answered_model`,
`created_at`. **`answered_provider` / `answered_model` are not yours to
send**: comms copies them from the job's answer (section 11) -- the
provider and model that answered -- and keeps them with the variant
after the job is gone.

### The feed in the reader's language

`GET /api/v1/threads/{tid}/messages?locale=<language>` pages exactly as
without it. Every item carries the message as always, and two more
keys:

| key | value |
|---|---|
| `variant` | when `variant_state` is `ready`: `locale`, `source_locale`, `body`, `job_key`, `answered_provider`, `answered_model`, `created_at`; otherwise `null` |
| `variant_state` | one of the five below, never empty |

The state, decided in this order -- the first that holds:

| | what is recorded for the message | `variant_state` |
|---|---|---|
| 1 | the variant in the reader's language, with text | `ready` |
| 2 | the variant in the reader's language, declined | `impossible` |
| 3 | the variant in the reader's language, none needed | `not_needed` |
| 4 | another variant whose `source_locale` is the reader's language | `not_needed` |
| 5 | the latest request in the reader's language, its job queued, in work or answered | `preparing` |
| 6 | the latest request in the reader's language, its job failed, expired or cancelled -- or deleted by retention, whatever its key names now | `impossible` |
| 7 | none of these | `not_requested` |

**`impossible` has two sources**, and both mean "there will be no
variant unless you ask again": the transport's -- the job ended without
an answer (row 6) -- and the content's -- you read the answer and
declined (row 2). A job that **answered** is `preparing` until you
write the variant: an answer saying "I can't" is still an answer
(comms does not read it), and `declined` is how you say so.

**`not_requested` is where you decide**: nothing was asked for that
language and nothing says the message is in it -- queue the model if
the reader needs it. The feed never queues anything by itself.

Without `locale` the feed is **exactly** what it was: no `variant`, no
`variant_state`.

### How long a variant lives

As long as its message: a message's variants and requests go with it.
A message goes only with its thread, when you delete the thread
(section 14): retention removes notifications, closing a thread is a
status change. **Forgetting a person keeps the
variants, as it keeps the bodies of their messages** (section 5) --
what happens to a forgotten person's words in a shared conversation is
your decision, for the variants as for the bodies.

### End to end

A client writes in German to a support operator who reads English.

1. The message is posted as always: `POST /threads/T/messages`, its id
   `M`.
2. You decide the operator needs English and queue your llm type
   (section 11) with your prompt, the text of `M` you read, and your
   schema -- `Idempotency-Key: translate:M:en`, a key of yours.
3. You record it:

       POST /api/v1/threads/T/messages/M/variant-requests
       Idempotency-Key: request:M:en
       {"locale": "en", "job_key": "translate:M:en"}

   The operator's feed with `?locale=en` says `preparing` for `M`.
4. The job's outcome is pushed (section 10); you read the job by its
   key (section 8), parse the answer with your schema: the text, and
   the language the model found -- `de`.
5. You write the variant:

       POST /api/v1/threads/T/messages/M/variants
       Idempotency-Key: variant:M:en
       {"locale": "en", "job_key": "translate:M:en",
        "source_locale": "de", "body": "I can't log in since yesterday"}

6. The feed with `?locale=en` gives `M` as written, its `variant` in
   English with the provider and model that answered, and
   `variant_state: ready`. With `?locale=de` -- the client's own feed --
   `M` is `not_needed`: the model found it written in German.

## 13. The thread list -- for the operator and for the client

`GET /api/v1/threads` lists **one reader's** threads, most recently
active first: an **operator's** -- the threads they may see -- or a
**client's** -- the threads in which they are the client, their
conversations with the other side and with support in one list.
Exactly one reader per call.

**Trust (spec §10.11): `operator`, `client` and `is_supervisor` are
taken on faith.** comms checks the service token, not who is asking.
Your proxy derives the reader from its session and never forwards one
the user sent: a client the user chose is the user reading someone
else's conversations, and the fault is the proxy's.

| parameter | value |
|---|---|
| `operator` | uuid -- the operator whose visible threads are listed: assigned to them, or unassigned in a section they serve |
| `client` | uuid -- the person whose threads as the client are listed; never one where they are the operator |
| `is_supervisor` | `true` widens an operator's read to every thread; with `client` it is 422 |
| `with_unread` | `true`: each row the reader takes part in carries `unread` -- their unread messages in it |
| `with_last_message` | `true`: each row carries `last_message` |
| `locale` | the reader's language (section 12's form); only with `with_last_message`, else 422 |
| `limit` | page size, 1..100 (section 5) |
| `cursor` | the previous page's `next_cursor` (section 5) |

Both readers, or none, is 422 `validation`; so is a parameter given
twice. The order is `COALESCE(last_message_at, created_at)`
descending, then `id` descending -- a message moves its thread up --
and the cursor walks it the same way for both readers.

**A row** is the thread: `id`, `client`, `operator_kind`,
`operator_value`, `assignee`, `kind`, `status`, `subject_type`,
`subject_id`, `title`, `priority`, `last_message_at`, `created_at`,
`revision` (section 14, "The thread's revision").
Opt-in keys are added to it, never anything else:

| key | when | value |
|---|---|---|
| `unread` | `with_unread=true`, on a row the reader takes part in | an integer: messages not sent by the reader, newer than their read pointer (`POST /threads/{id}/read`). On the client's list every row has it; on an operator's, an unclaimed section thread in their pool has none -- not theirs, which a zero would hide |
| `last_message` | `with_last_message=true`, on every row | `id`, `sender`, `body`, `created_at`; with `locale` also `variant` and `variant_state`; `null` when the thread has no message |

**Without these parameters every row is exactly what it was.**

`last_message` is the message the thread's feed gives first: the
newest by `created_at`, and of two of the same instant the one with
the greater `id`. It is what is stored -- comms translates nothing and
keeps no copy for you.

### The preview in the reader's language

With `locale`, `last_message` carries `variant` and `variant_state`
exactly as an item of the feed in that language does (section 12) --
the same decision, made by the same code. A person who must never see
an answer in a language they do not read should be shown by this:

| `variant_state` | show in the row |
|---|---|
| `ready` | `variant.body` -- the message in the reader's language |
| `not_needed` | `body` -- the message is already in the reader's language |
| `preparing` | not `body`: a translation is on its way |
| `impossible` | not `body` silently: there will be no translation -- your decision what to say |
| `not_requested` | not `body`: **nothing has been translated yet -- do not show the original as if it were the reader's language**; decide whether to ask a model (section 12) |

## 14. Thread verbs -- claim, assign, release, status, retag

The operator side of a conversation. Every verb answers the thread in
its current state; section 5 says why each one is safe to repeat.

**Trust (spec §10.11): `operator` is the actor and is taken on faith.**
comms checks the service token, not who is asking. Your proxy puts the
operator from its own session and never forwards one the user sent.

| call | body | who may call | answer |
|---|---|---|---|
| `POST /threads/{id}/claim` | `operator` | an operator who serves the thread's section | `{claimed, thread}`; 409 `conflict` when another operator holds it |
| `POST /threads/{id}/assign` | `operator`, `assignee` | the thread's assignee, or an operator who serves its section | `<thread>`, its `assignee` the one named |
| `POST /threads/{id}/release` | `operator` | the thread's assignee, or an operator who serves its section | `<thread>`, its `assignee` `null` |
| `POST /threads/{id}/status` | `operator`, `status` | the thread's assignee; on a section thread also an operator who serves its section | `<thread>` |
| `POST /threads/{id}/retag` | `operator`, `section`, `subject_type`, `subject_id` | as for `status` | `<thread>`, back in the new section's pool (section 5) |

"Serves the section": a section whose roster was declared
(`section_membership_changed` with `member: true`, section 7) is served
by its members, and a section whose operators were all removed is served
by nobody -- its pool shows to nobody, nobody may claim it, and a new
message in it pings nobody; a section whose roster was never declared
is served by every operator, as before any roster existed. The thread's
assignee may act on it even after leaving the roster -- whoever took a
conversation can finish it or hand it on. A section emptied before comms
3.14.0 has no record of its roster and is served by every operator until
you declare a member of it again.

The right is decided when the call writes: an operator removed from the
roster while their call is in flight either acted before the removal or
gets 403 -- the removal never lands between the check and the write.

### Handing a ticket over -- `assign` and `release`

Only a **section** thread changes hands. A DM's operator is its master,
fixed by the form: `assign` and `release` refuse it.

`assign` hands the thread to `assignee` -- over whoever holds it, or out
of the pool. `assignee` must serve the thread's section. Once it is
done the new assignee writes into the thread and the previous one no
longer can (`POST /threads/{id}/messages` answers them 403). `release`
returns the thread to its section's pool: no assignee, claimable again.

**A release calls nobody.** No notification goes to the section's
roster, and none to anybody on an `assign`. The released thread is in
the pool's list again (`GET /threads?operator=`, section 13); the next
message in it pings the roster as for any thread in the pool. If your
operators must be told now, tell them yourself.

**Two calls that cross.** comms pins each write to the thread as the
call found it -- its assignee and its section. A claim, an assign, a
release or a retag that landed in between makes the later call lose
rather than write over it: 409 `conflict` -- read the thread and decide
again. Of two crossing calls exactly one changes the thread. The same
call twice is not a crossing: the second finds its own outcome and
answers 200.

| status | class | when |
|---|---|---|
| 404 | `not_found` | no such thread; no such `assignee` recipient |
| 403 | `forbidden` | `operator` is neither the thread's assignee nor serves its section |
| 422 | `validation` | the thread is a DM; `assignee` does not serve the section; a body field missing, `null` or unknown |
| 409 | `recipient_deleted` | `assignee` was deleted |
| 409 | `conflict` | the thread changed between your read and the write |

### Status

Three statuses: `open`, `resolved`, `closed`. A manual move, by row
the current status, by column the one asked for:

| from \ to | `open` | `resolved` | `closed` |
|---|---|---|---|
| `open` | no-op | yes | yes |
| `resolved` | yes | no-op | yes |
| `closed` | yes | 422 | no-op |

The same matrix for a DM and for a section thread. "no-op" answers 200
with the thread unchanged; 422 is `validation`. Besides the manual
moves, a message from the client returns a `resolved` or `closed`
thread to `open`, as it always did; a message from the operator side
moves nothing. Two status calls that cross queue on the thread: the
second is decided on the status the first left.

**Closing a section thread tells the client** (`msg.thread_closed`):
comms' maintenance pass issues the notice shortly after the close.
**Returning the thread to `open` -- by hand or by the client's message
-- before the notice is issued cancels it:** comms never issues it for
a thread that is open again. A notice issued before the reopen is
delivered like any other. A DM is never announced.

**Returning a thread to `open` does not restart its idle clock.**
Auto-close ("How long comms keeps things") measures silence from the
last message, and a manual reopen writes no message. A thread that has
been silent longer than that and is reopened by hand is closed again by
the next auto-close pass -- a section thread with a new notice to its
client. If your operators reopen idle conversations, write into the
thread when reopening it.

### The thread's revision

Every answer that carries a thread -- `POST /threads`, every row of
`GET /threads`, `claim` (in its `thread`), `assign`, `release`,
`status`, `retag` -- carries `revision`, an integer: the thread's state
as of that answer, after the call's own write.

**A thread starts at 1, and every write of it raises the number by
one** -- whoever writes: your calls (`claim`, `assign`, `release`,
`status`, `retag`), a message in the thread (it moves the thread's
activity; a client's message also reopens it), and comms itself
(auto-close; the bookkeeping of the close notice). So the number can
grow while nothing you read changed, and it grows on writes that do not
touch the assignee. A call that writes nothing -- a repeat that finds
its outcome already there, a claim of a thread somebody holds, a
status asked for that the thread already has -- leaves it as it was.

**Keep your copy of a thread only if the answer's `revision` is greater
than the one you keep.** Two answers about one thread can reach you in
the other order -- two hand-overs, a hand-over and a status -- and the
greater number is the later state. Compare numbers of ONE thread only:
two threads' numbers mean nothing to each other, and a deleted thread
ends its sequence (a new thread of the same subject starts at 1 under a
new id).

### Deleting a thread

`DELETE /api/v1/threads/{id}` -- no body, no actor -- answers **204**,
and nothing else for a thread that is not there: never created, or
deleted already. A repeat after a lost response ends where the first
call did. Who may delete, and why (spam, a retention rule of yours), is
your decision: comms takes the service token and asks nothing more.

**What goes**, in one transaction: the thread, every message in it --
whoever wrote it -- the variants and variant requests of those
messages (section 12), and the participants' read pointers in it.

**What stays**: the people (their recipients); the notifications the
thread has already given birth to; a model's job asked for one of its
messages, and the job's answer, until notification retention (above).

**After it, the thread is a thread that never existed.** Every route
that names it answers 404 `not_found` -- the messages and the feed,
`unread-count`, `read`, the variant routes, `claim`, `assign`,
`release`, `status`, `retag`. The thread lists, `POST
/threads/unread-counts` and the unread summary do not contain it.

**The feed of a thread that does not exist is 404, not an empty page;
its `unread-count` is 404, not 0.** This holds for a deleted thread and
for an id that never was one alike. A malformed `cursor`, `limit` or
`locale` is still 422 first.

**A message ping or a close notice already issued is delivered.** It
does not carry the conversation's text, and its link
(`open_thread__<thread id>`) then leads your app to a thread that
answers 404 -- show the person that the conversation is gone. A close
notice not issued yet when the thread is deleted is never issued.

**A new thread of the same subject is a new thread**, with a new id: a
DM of the same pair, a ticket about the same entity. The same goes for a
repeat of the old create request: its `Idempotency-Key` went with the
thread, so `POST /threads` with it creates a new one -- as a job's key
is free again after notification retention.

**A model's job for a message of the deleted thread** runs to its
outcome as any job; writing the variant from its answer is a 404.

**Calls that cross a deletion.** A write on the thread that starts
while it is being deleted either finishes first -- and what it wrote
goes with the thread -- or waits for the deletion and answers 404. A
read does not wait: it answers the thread as it was, or 404 -- and a
feed page read in the very instant the deletion lands can come back
empty. None of them fails otherwise.

**Forgetting a person and deleting a thread, side by side.** Forgetting
(section 5) keeps the threads and the bodies of the forgotten person's
messages -- a conversation belongs to both sides. Deleting a thread
removes the messages of both sides in it. The two do not conflict: the
first is about a person, the second about a conversation.

## 15. The seams

The seams are the values comms and the product hand each other by name,
each through its own `primer.yaml` (`source: seam`).

**The seams: what comms gives the product.** The product takes each by
the same name, as a seam from comms (`source: seam, from: comms`):

| seam | what it is |
|---|---|
| `COMMS_API_URL` | the address of the comms HTTP API. Internal: no host port, no route from outside -- only the product's services paired with comms reach it |
| `COMMS_SERVICE_TOKEN` | the shared secret the product presents as `Authorization: Bearer <token>` on every call to the comms API; minted once, comms and the product carry the same value |
| `COMMS_EVENTS_ADDRESS` | `<host>:<port>` of comms' Redis, the point `events` -- where the relay writes `notification_request` into the stream `comms:events` and the push stream `comms:events:changes` is read (sections 7, 10); no scheme |
| `COMMS_EVENTS_PASSWORD` | the password of that Redis; minted |
| `TELEGRAM_BOT_URL` | `https://<host>/<bot username>` of the bot comms sends through, derived by comms from the bot's token and the instance's link host; only with the `telegram` option |
| `TELEGRAM_BOT_TOKEN` | the token of the bot comms sends through, asked of the operator once; only with the `telegram` option. For the transition: the product checks Mini App sign-in with it until it checks it by Telegram's public key, and then the seam is removed (the KNOWN CEILING at this name in `primer.yaml`) |
| `TELEGRAM_BOT_ID` | the numeric id of the bot comms sends through, 9-10 digits, derived by comms from the bot's token; only with the `telegram` option (`when: telegram`). No secret: the machine keeps it in its journal and out of the box's secrets |

**The stream names are fixed.** The relay XADDs into the stream
`comms:events`; comms reads it as its consumer group `comms`. A relay
pointing at another stream is not an error anywhere: it writes where
nobody reads, and the notifications simply never arrive, with no
failure to see on either side.

**The machine.** comms from 4.6 on is installed by Primer's machine
0.1.21 or newer: an older one refuses its `primer.yaml`, whose
`TELEGRAM_BOT_ID` is a derived value with `secret: false`.

**The seams comms takes from the product.** The product gives each under
the same name in its `provides`; comms takes it with `source: seam,
from: product`:

| seam | what it is |
|---|---|
| `PRODUCT_STORAGE_ADDRESS` | `<host>:<port>` of the point of the product's object store, no scheme -- the one place an audio link may point (section 11). The product declares it as a point of one of its stacks; the machine puts comms' three processes on that point's network. Under `when: llm`: with the option on, the machine requires it, so a product with no such point is refused by the machine's plan; with the option off, nothing is required of the product -- the machine writes its literal into the seam and makes no network |
| `OAUTH_ISSUER` | comms' public address, `https://auth.<domain>/` -- the door of the AI clients (the option `oauth`). Under `when: oauth`: with the option off, nothing is required of the product -- the machine writes its literal into the seam and comms does not read it; with the option on, an https address, or comms refuses to start. The door itself comes in the following steps of 4.6 |
| `OAUTH_RESOURCE_URL` | the address of the product's MCP, `https://...` as the machine renders it. Under `when: oauth`, as `OAUTH_ISSUER` |

`PRODUCT_STORAGE_ADDRESS`, with the llm channel on, given in another form
than `<host>:<port>` -- a lower-case name or an IPv4 address without a
trailing dot, a port from 1 to 65535 -- refuses comms' start; empty, comms
starts, and every audio link is rejected. With the llm channel off, comms
does not read it, whatever it holds.

## 16. Signing a person in through Telegram

With the option `login` (section 3a) comms signs a person in through
Telegram for the product: OpenID Connect, a code with PKCE (`S256`).
The product starts the sign-in, sends the browser to Telegram, takes
the browser back on its own address and hands comms what Telegram gave
it; comms exchanges the code, checks Telegram's `id_token` and answers
with the person. Whom to let in is the product's decision: comms says
who the person is, never whether they may enter. Two routes, behind the
service token like every `/api/v1` route; with the option off neither
exists -- `404` `not_found`, as any unknown route.

### The steps of a sign-in

| # | who | what |
|---|---|---|
| 1 | browser -> product | the person asks to sign in with Telegram |
| 2 | product -> comms | `POST /api/v1/login/start` |
| 3 | comms | makes the `state` and the PKCE verifier, records the attempt for 10 minutes, answers with `state`, `authorize_url` and `expires_at` |
| 4 | product -> browser | puts the `state` in a cookie of its own (`HttpOnly`, `Secure`, `SameSite=Lax`, for the life of the attempt) and answers `302` to `authorize_url` |
| 5 | browser <-> Telegram | the person confirms the sign-in at Telegram; Telegram sends the browser back to `redirect_uri` with `code` and `state` |
| 6 | product | compares the `state` of the address with the `state` of its cookie. No cookie, or another value: the product refuses, and comms is not called |
| 7 | product -> comms | `POST /api/v1/login/complete` |
| 8 | comms -> Telegram | exchanges the code, fetches Telegram's keys, checks the `id_token` |
| 9 | comms -> product | the person, or a refusal |
| 10 | product | decides by `subject` whom it lets in: its own person gets its session, a stranger its refusal |

### `start`

    POST /api/v1/login/start

| field | value |
|---|---|
| `provider` | required: `"telegram"`, the one provider |
| `redirect_uri` | required: 1..2048 characters, the scheme `https`, a host, a port of 1-65535, a path and a query if you want them, no fragment, no user or password; visible ASCII characters alone (a host beyond ASCII in punycode), none of the backslash, the double quote or the angle brackets -- the product's return address. comms keeps it with the attempt and sends it on the code exchange itself. comms has no list of allowed addresses: that list is the bot's Redirect URIs in BotFather (below), and Telegram refuses an address not on it at step 5 |
| `bot_access` | optional, `false`: `true` asks Telegram for the scope `telegram:bot_access` too -- the bot's right to write to the person after the sign-in |

Any other field, or a value of another JSON type (`"true"` is no
boolean), is `422` `validation`, naming the field and never its value
(section 5); nothing is kept of a refused start.

The answer -- here of a start with `bot_access: true`:

**`POST /api/v1/login/start` -- 200**

```json
{
  "state": "Yp3kQ9xWv2mN8rT5sL1cA7dF4gH6jK0zB3nM5pR8tU1",
  "authorize_url": "https://oauth.telegram.org/auth?client_id=7000000001&redirect_uri=https%3A%2F%2Fproduct.example.org%2Fauth%2Ftelegram%2Freturn&response_type=code&scope=openid+profile+telegram%3Abot_access&state=Yp3kQ9xWv2mN8rT5sL1cA7dF4gH6jK0zB3nM5pR8tU1&code_challenge=E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM&code_challenge_method=S256",
  "expires_at": "2026-12-01T10:10:00.482913+00:00"
}
```

| field | what it is |
|---|---|
| `state` | the attempt's name: 43 characters of `[A-Za-z0-9_-]` (32 random bytes). The cookie of step 4 keeps it; `complete` takes it back as it is |
| `authorize_url` | where to send the browser: Telegram's `https://oauth.telegram.org/auth` with `client_id` (the bot's id), `redirect_uri`, `response_type=code`, `scope` (`openid profile`, and `telegram:bot_access` when asked), `state`, `code_challenge` and `code_challenge_method=S256`. Send it as it is |
| `expires_at` | when the attempt expires: 10 minutes after the start. ISO 8601 in UTC with the offset `+00:00`, never `Z`; the fraction of a second is there unless it is zero. Read it with a parser of ISO 8601, not by its length |

### `complete`

    POST /api/v1/login/complete

| field | value |
|---|---|
| `state` | required: the `state` Telegram brought back at step 5 -- after step 6, the cookie's. Of exactly the form `start` gives, or `422` `validation` before anything else is done |
| `code` | required: Telegram's `code` of step 5, a string of 1..2048 characters |

**The attempt is taken first.** comms takes the attempt -- once, ever
-- and commits that before it asks Telegram anything. Once `complete`
has got that far, the attempt is spent whatever the outcome: the next
`complete` of the same `state` is `login_replayed`, even while the first
one still runs. Then comms makes two requests to Telegram, the code
exchange and its keys, at most 10 seconds each: give `complete` a
timeout of at least 25 seconds. Nothing is retried; after any refusal
the sign-in begins again with `start`.

The answer, the person:

**`POST /api/v1/login/complete` -- 200**

```json
{
  "provider": "telegram",
  "subject": "123456789",
  "verified_at": "2026-12-01T10:03:12.654321+00:00",
  "telegram": {
    "id": 123456789,
    "first_name": "Anna",
    "last_name": null,
    "username": "anna",
    "photo_url": "https://t.me/i/userpic/320/anna.jpg",
    "bot_access_granted": true
  }
}
```

| field | what it is |
|---|---|
| `provider` | `"telegram"` |
| `subject` | the person's id at the provider, a string: for Telegram the Telegram id in decimal digits -- never the token's `sub`. Compare it as a string; do not parse it |
| `verified_at` | when comms checked the `id_token`; the form of `expires_at` |
| `telegram.id` | the Telegram id, an integer 1..2^63-1. Telegram's token carries it as a number or as a string of digits; comms answers a number |
| `telegram.first_name` | a string or `null`: the token's `given_name`, else its `name` |
| `telegram.last_name` | a string or `null`: `family_name` |
| `telegram.username` | a string or `null`: `preferred_username` |
| `telegram.photo_url` | a string or `null`: `picture` when it is an address with the scheme `https`, a host, a port of 1-65535, a path and a query if any, no fragment, no user or password, of visible ASCII characters alone and none of the backslash, the double quote or the angle brackets; else `null` |
| `telegram.bot_access_granted` | a boolean: this sign-in gave the bot the right to write to the person. `true` only when `start` asked (`bot_access: true`) and Telegram's answer to the code exchange either names no `scope` -- then the scope granted is the one asked (RFC 6749 §5.1) -- or names one that holds `telegram:bot_access`. It says nothing of a right the person gave the bot otherwise |

Every key is always there: a value that may be `null` is `null`, never
absent, and an empty string from Telegram is `null` too. The scopes
asked are `openid profile`, and `telegram:bot_access` when asked; the
phone is never asked.

**What the `id_token` must pass** before anything of it is answered:
the signature, by Telegram's published key named by the token's `kid`
(a token without `kid` is refused); the algorithm `RS256` or `ES256` --
any other is refused before a key is looked at; `iss`
`https://oauth.telegram.org`; `aud` the bot's id; `exp` and `iat`
present and right against the moment of the check, with 30 seconds for
the clocks of the box and of Telegram; an `id` that is a Telegram id.
Any failure is `502` `id_token_invalid`.

**Why the product can trust the answer.** The person reaches the product
only in comms' answer to the product's own request, inside the box and
under the service token: the browser never carries it. comms answers
only for a `state` it gave at `start` (32 random bytes), and the code is
exchanged with that attempt's verifier and `redirect_uri`: a code given
under another attempt is not exchanged by Telegram.

### Refusals of a sign-in

Each class travels with the status of its row of the table in section
5. The bodies are the common form of section 5, without `fields`; the
class is the contract, the message is for a human:

**`POST /api/v1/login/complete` -- 404 `login_unknown`**

```json
{"error": {"class": "login_unknown", "message": "the sign-in is not known; begin it again"}}
```

**`POST /api/v1/login/complete` -- 410 `login_expired`**

```json
{"error": {"class": "login_expired", "message": "the sign-in has expired; begin it again"}}
```

**`POST /api/v1/login/complete` -- 409 `login_replayed`**

```json
{"error": {"class": "login_replayed", "message": "the sign-in was completed already; begin it again"}}
```

**`POST /api/v1/login/complete` -- 422 `provider_refused`**

```json
{"error": {"class": "provider_refused", "message": "Telegram refused the sign-in; begin it again"}}
```

**`POST /api/v1/login/complete` -- 503 `provider_unavailable`**

```json
{"error": {"class": "provider_unavailable", "message": "Telegram could not be asked; begin the sign-in again later"}}
```

**`POST /api/v1/login/complete` -- 502 `id_token_invalid`**

```json
{"error": {"class": "id_token_invalid", "message": "Telegram's answer did not prove the person"}}
```

What to do is in the table of section 5: every one of them is answered
by beginning the sign-in again with `start`. The API's own refusals
come as on every route: `422` `validation`, `401` `unauthorized`, and
`503` `unavailable`. A `503` `unavailable` of `complete` leaves unknown
whether the attempt was taken: a repeat of the same request completes
the sign-in or answers `login_replayed` -- then begin again.

### The browser is the product's to bind

**The attempt is bound to the browser by the product**: the cookie with
the `state` (step 4) and its comparison at the return (step 6). Without
them a sign-in can be swapped: someone starts a sign-in with their own
Telegram account and slips the person the return link -- the person's
browser comes back with that code and that `state`, and the sign-in
completes as the other account. comms never sees the browser and
cannot check this.

### The bot and BotFather

The sign-in goes through the bot comms sends through (the `telegram`
option): Telegram's OpenID Connect client is the bot itself, its client
id the bot's id, which comms reads from the bot's token -- no key of the
instance holds it. Hence `login` needs `telegram` (section 3a).

**What the instance's owner does in BotFather by hand, once:** the bot
-> **Login Widget** -> **Switch to OpenID Connect Login** -> **Redirect
URIs** (Allowed URLs in Telegram's documentation): registers the
product's return address -- the `redirect_uri` the product sends to
`start`, exactly; several domains, several addresses. There too are the
**Client ID** -- the bot's id -- and the **Client Secret**, which is the
answer to the deploy machine's question `TELEGRAM_LOGIN_CLIENT_SECRET`.
The signing algorithm stays as it is: `RS256` by default, `ES256`
allowed; any other is refused by comms (`id_token_invalid`).

A wrong secret does not stop comms from starting: it is checked by
Telegram alone, and the first `complete` answers `provider_refused`.

### What comms writes to its log

One line per outcome of a `complete` whose body was the contract's:
`login_completed`, with the provider and the status of Telegram's last
answer, or `login_refused`, with the provider, `error_class`, `reason`
-- the word of the reason (`expired`, `invalid_grant`, `token_status`,
`signature`, ...) -- and `telegram_status`, the status of Telegram's
answer it stopped at (`null` where Telegram was not asked or did not
answer). The API's own refusals -- `validation`, `unauthorized`,
`unavailable` -- are written by the API's common lines, not these. No
line ever holds the `state`, the `code`, the verifier, the `id_token`,
the client secret, Telegram's keys, the Telegram id or the person's
data.

### What Telegram did on the live sign-in of 24.11.2026

Observations of Telegram, not rules of comms; Telegram may change them:

- it refused the code exchange with HTTP `200` and `{"error":
  "invalid_grant"}` -- for a wrong code and for a wrong client secret
  alike. The two cannot be told apart: both are `provider_refused`.
  comms reads the refusal off the body; an answer other than `200` is
  `provider_unavailable`;
- it did not ask the person about the bot's right and answered a
  `scope` without `telegram:bot_access`: `bot_access_granted` was
  `false`. A product that has to write to the person does not count on
  the sign-in for it: the person presses `/start` in the bot;
- its `id_token` carried `id` as a string of digits;
- the Client ID BotFather showed was the bot's id.

### A stand-in of comms in the product's tests

The product's tests fake comms by the answers above: the two routes,
their bodies, the person and the six refusals. The fake's
`authorize_url` may point at a stub of the product's own that sends the
browser straight back to `redirect_uri` with any `code` and the same
`state`: Telegram is not needed there. The answers above are held equal
to comms' own by comms' tests -- their keys, their types, their fixed
values exactly, the rest by form: an answer of comms that changes
without its sample here is a red CI of comms.

## 16a. Signing a person in by a code sent by e-mail

With the option `login_email` comms proves for the product that a
person holds a mailbox: it sends a code of six digits to the address,
checks the code the person types back, and answers with the address.
Whom to let in, which account the address opens, what a link binds --
that is the product's decision: comms proves the mailbox, never whether
the person may enter. Two routes, behind the service token like every
`/api/v1` route; with the option off neither exists -- `404`
`not_found`, as any unknown route.

**The option.** `login_email` in your passport's options, needing the
option `email` (an instance with `login_email` and without `email`
does not start, naming both). The machine mints its one secret,
`LOGIN_CODE_PEPPER`, under `when: login_email`; you give nothing. The
code goes by a letter of the type `login.email_code`, which YOUR
profile declares and whose texts are yours: channels exactly `[email]`,
the lane `interactive`, an email `subject` and `body` in every language
of the instance, and no `address_target` -- the start refuses a profile
without them, naming the type and what is missing. Its variables are
`code`, `expires_minutes`, `purpose` and `link_label` (empty but for a
link: one template serves every purpose). The type is the sign-in's
own: a request of yours of the type `login.email_code` is refused.

### The steps of a sign-in

| # | who | what |
|---|---|---|
| 1 | browser -> product | the person gives an address |
| 2 | product -> comms | `POST /api/v1/login/email/start` with the address, the purpose and the browser's IP |
| 3 | comms | records the attempt for 10 minutes and sends the code to the address -- unless a limit or the lock says otherwise |
| 4 | comms -> product | `attempt` and `expires_at`, the same answer for every address |
| 5 | product | binds the `attempt` to the browser's session (a cookie of its own, `HttpOnly`, `Secure`, for the life of the attempt) and asks the person for the code |
| 6 | product -> comms | `POST /api/v1/login/email/complete` with the session's `attempt` and the code |
| 7 | comms -> product | the proven address, or a refusal |
| 8 | product | checks the `purpose` of the answer, then decides by `subject` |

### `start`

    POST /api/v1/login/email/start

| field | | what |
|---|---|---|
| `purpose` | required | `sign_in`, `verify`, `reset` or `link` -- one mechanism; your template tells them apart |
| `address` | required | one address by the strict rule: exactly one `@` with a name before it and a domain after it, the domain of labels joined by dots none of them empty, no whitespace, nothing unprintable, none of `<` `>` `(` `)` `"` `\` `:` `,` `;` `[` `]`, at most 320 characters -- the forms RFC 5321 allows besides (a quoted name, a domain as an IP literal) are refused by decision. The letter goes to it as you sent it; the `subject` is it in lower case |
| `link_label` | a link's | for `link`, required, 1..200: what the link binds, for the letter -- the mailbox's holder can refuse it; refused for another purpose |
| `link_key` | a link's | for `link`, required, 1..128: your opaque, stable key of what is bound; the limit of a link counts by it; refused for another purpose |
| `client_ip` | optional | the browser's IP, as you see it -- comms sees no browser. Without it there is no limit by IP |
| `language` | optional | the letter's language, one of the instance's `LANGUAGES`; without it, the default |

Any other field is refused. Every refusal of the body is `422`
`validation` naming the field, never its value.

**`POST /api/v1/login/email/start` -- 202**

```json
{"attempt": "Yp3Gd4sQk0mWZx1vR7nTb9cLh2fJe5aU8iPo6yKw-Zs", "expires_at": "2026-12-05T10:13:12.000123+00:00"}
```

The answer is THE SAME for every address -- one that exists for you or
not, one comms has locked (below): a locked address gets no letter, and
nothing in the answer says so.

**`POST /api/v1/login/email/start` -- 429 `rate_limited`**

```json
{"error": {"class": "rate_limited", "message": "too many sign-ins started; begin again after Retry-After"}}
```

With `Retry-After`: the whole seconds until a start of the same would
be taken. Nothing was started.

### `complete`

    POST /api/v1/login/email/complete

| field | | what |
|---|---|---|
| `attempt` | required | as `start` gave it: 43 characters of `[A-Za-z0-9_-]` |
| `code` | required | six digits; another form is `422` `validation` and is not counted as a wrong code |

**`POST /api/v1/login/email/complete` -- 200**

```json
{"provider": "email", "subject": "anna@example.com", "verified_at": "2026-12-05T10:05:01.000456+00:00", "email": {"address": "Anna@Example.com"}, "purpose": "link", "link_label": "Telegram @anna"}
```

`subject` is the address in lower case -- compare it as a string;
`email.address` is the address as you sent it; `link_label` comes for a
link alone.

**`POST /api/v1/login/email/complete` -- 422 `code_wrong`**

```json
{"error": {"class": "code_wrong", "message": "the code is wrong; try again", "attempts_left": 3}}
```

**`POST /api/v1/login/email/complete` -- 410 `code_exhausted`**

```json
{"error": {"class": "code_exhausted", "message": "too many wrong codes: the sign-in is closed; begin it again"}}
```

**`POST /api/v1/login/email/complete` -- 404 `login_unknown`**

```json
{"error": {"class": "login_unknown", "message": "the sign-in is not known; begin it again"}}
```

**`POST /api/v1/login/email/complete` -- 410 `login_expired`**

```json
{"error": {"class": "login_expired", "message": "the sign-in has expired; begin it again"}}
```

**`POST /api/v1/login/email/complete` -- 409 `login_replayed`**

```json
{"error": {"class": "login_replayed", "message": "the sign-in was completed already; begin it again"}}
```

### The refusals

| class | status | when |
|---|---|---|
| `validation` | 422 | a body of another form: the field named, never its value |
| `rate_limited` | 429 | a start over a limit -- of the address, of the `client_ip`, of the `link_key`; `Retry-After` |
| `login_unknown` | 404 | no such attempt, or one older than a day |
| `login_expired` | 410 | ten minutes have passed since its `start` |
| `login_replayed` | 409 | the attempt was taken already |
| `code_wrong` | 422 | a wrong code; the attempt lives; `attempts_left` |
| `code_exhausted` | 410 | the fifth wrong code; the attempt is closed |

### The numbers

| what | value | comms' name |
|---|---|---|
| digits of a code | 6 | `CODE_DIGITS` |
| the life of an attempt | 10 minutes | `CODE_LIFETIME` |
| wrong codes before the attempt closes | 5 | `MAX_WRONG_CODES` |
| starts of one address, every purpose together | 5 | `ADDRESS_STARTS` |
| ... in a window of | 1 hour | `ADDRESS_WINDOW` |
| starts from one IP (an IPv6 address counts by its `/64`, an IPv4-mapped one as its IPv4) | 20 | `IP_STARTS` |
| ... in a window of | 1 hour | `IP_WINDOW` |
| distinct addresses of one `link_key` | 5 | `LINK_ADDRESSES` |
| ... in a window of | 24 hours | `LINK_WINDOW` |
| closed attempts that lock an address | 3 | `LOCK_DEATHS` |
| ... within | 1 hour | `LOCK_SPAN` |
| the lock lasts, from the last of them | 1 hour | `LOCK_TIME` |
| an attempt is kept | 24 hours | `CODE_KEEP` |

**The lock is silent.** An address is locked for `LOCK_TIME` from the
last attempt of it closed by wrong codes that, counting itself, makes
`LOCK_DEATHS` such closes within `LOCK_SPAN` up to it (the numbers
above). An attempt started while the address is locked closes by wrong
codes as any other and counts the same: a close that makes
`LOCK_DEATHS` within `LOCK_SPAN` again moves the end of the lock on; one
that does not, does not. An attempt left to its term closes by no wrong
code and counts nothing. While locked, the address's start is answered
as any other, no letter goes, and no code of six digits opens its
attempt -- each is a wrong one, to the attempt's close. The limits are
not silent: `429` with `Retry-After`.

### The job of the letter -- what you see of it

The letter of a code is a job of comms' own, of the type
`login.email_code`, under a key you never sent: `login.email_code:`
and the SHA-256 of the `attempt`, in lower-case hex. It is in the feed
of changes (section 9) and can be read by its key (section 8) as any
job -- its `target_type` `address`, its `target_value` a keyed
fingerprint, never the address -- and it is pushed to you (section 10)
when your profile gives `login.email_code` a `push_on`. The `attempt`
in your hands, its key is yours to compute. So you see what the answer
of `start` hides: an attempt of a locked address has no job and no
letter (a start refused with `429` has no attempt at all). Keep it from
the person -- whatever the job says, the screen says what it says for
every address.

### What the product must do

- **Bind the `attempt` to the browser's session** -- a cookie of yours,
  `HttpOnly` and `Secure`, for the life of the attempt -- and send
  `complete` only with the session's own `attempt`. Without it, a code
  typed into one browser completes another's sign-in.
- **Check the `purpose` of the answer** of `complete` against the step
  you are in: an attempt started as `verify` must not open a `reset`.
- **Send the browser's IP as `client_ip`** on every `start`. Without it
  there is no limit by IP: one client may start for every address it
  wants, five an hour each.

### What comms keeps

An attempt: **24 hours** from its `start`, the worker removing it within
an hour after. The code -- never; only its HMAC under the instance's
pepper. The address, as you sent it, until the attempt is taken or
closed -- or, left open, until it is removed; the limits keep a keyed
fingerprint of it and of `link_key` and the IP, nothing in the clear.
The letter keeps the address and the code (masked) until it is sent,
fails or expires, then forgets them. Nothing of it reaches a log.

## How long comms keeps things

The questions every product asks once, answered here so the answer is
not a trip through our source. The numbers are the defaults; a model's
answer is kept by its type.

- **Notification history**: **90 days** by default. A notification in
  a terminal state (and its deliveries) is removed by the worker's
  retention pass after that many days, counted from the latest of its
  creation, its `scheduled_at` and its `expiry_at` -- a job sent late
  lives its days from when it was due, and a job with a deadline from
  that deadline: as long as its event could still be delivered, and
  that many days after, its key is taken and a replay of it is the same
  job (section 7) -- except a `cancelled` one, counted from its
  creation: a cancel is the one outcome a job can reach before it is
  due, and a reminder cancelled years ahead is not kept for those
  years. Nothing is removed while a delivery is still pending, nor
  while a push of the job (section 10) is still owed -- it goes once
  comms has published it.
- **A model's answer** (section 11): the type's `answer_keep`, default
  **24h**, counted from the answer; the letter it answered, and the
  link to its audio body, are deleted at the job's outcome; the body
  itself is never kept. None outlives the notification history.
- **A thread**: until you delete it -- `DELETE /threads/{id}`
  (section 14) removes it with its messages, their variants and
  variant requests, and the read pointers. comms deletes no thread by
  itself, on no schedule.
- **Threads closing themselves**: after **30 days** with no activity
  by default. A thread silent for that long is closed by the
  same worker. Closing is a status change -- the thread, its messages
  and the participants' read pointers stay.
- **A message's variants** (section 12): as long as the message, which
  goes with its thread when you delete the thread -- and forgetting a
  person keeps them, as it keeps the bodies of their messages.

- **An event in `comms:events`** (section 7): until comms is done with
  it -- processed, a duplicate, refused under its key or by its class,
  or dropped --, then it is deleted from the stream, right after comms
  has recorded its outcome and acknowledged it; at its start comms also
  deletes what it was done with and the stream still holds (events of
  earlier versions among them). An event comms holds (a failure of
  comms', section 7) and one it has not read yet stay until it is done
  with them -- none is lost. Your outbox writes as before. The push
  stream `comms:events:changes` (section 10) is another stream and keeps
  its own `MAXLEN`.

- **An entry comms cannot take** (section 7, what "dropped" is):
  nowhere. It is acknowledged and leaves one line in comms' log, its
  address without its letter; nothing is replayed -- once the cause is
  fixed, your outbox sends the event again.

- **A sign-in attempt** (section 16): **24 hours** from its `start`,
  completed or not; the worker removes it within an hour after. Its
  PKCE verifier is erased the moment `complete` takes the attempt. What
  an attempt keeps is no person: the fingerprint of its `state` (never
  the `state` itself), the provider, the `redirect_uri`, whether
  `bot_access` was asked, its times. Who signed in -- the Telegram id,
  the name, the username, the photo -- passes through comms into the
  answer of `complete` and is kept nowhere. Telegram's keys are fetched
  for every sign-in and not kept either.

- **A sign-in attempt by a code** (section 16a): **24 hours** from its
  `start`, taken, closed or left open; the worker removes it within an
  hour after. The address as you sent it until the attempt is taken or
  closed -- left open, until it is removed --; the code never, only its
  HMAC; the address, the `link_key` and the IP for the limits as keyed
  fingerprints only. The letter of the code keeps the address and the
  code, masked, until it is sent, fails or expires.

- **A letter to an address** (section 3, `address_target`): the
  address as you sent it until the job's outcome, then it is erased;
  the job keeps none, and no log line carries it. The letter's language stays with the job until retention
  removes it.

- **The HTML of a letter in the request** (`content_html`, section 3b):
  with its job, as its `title` and `body` are, until retention removes
  the job.

A product that needs history kept longer than comms keeps it should
retain its own copy: comms is the delivery service, not the archive.
