# =============================================================================
# COMMS Service -- the door of the AI clients: what comms knows of them
# (the option `oauth`, v4.6)
# =============================================================================
#
# An AI client names itself by the address of its document (Client ID
# Metadata Documents): comms checks the address, fetches the document from
# a public address only, checks it and keeps a copy for a day
# (app/oauth/cimd.py, app/oauth/copies.py). The worker deletes the copies
# past their term (app/worker.py run_maintenance_pass).
#
# The hosts come in as an argument: the authorization endpoint of
# comms-auth (app/auth.py, O-6) passes the instance's. The start of a
# request (app/oauth/authorize.py) keeps a good one for the sign-in; its
# pages are drawn from the brand's texts (app/oauth/page.py); its calls are
# held to a limit by the client's address, in memory (app/oauth/limits.py).
# comms keeps no personal data here -- a client's document is the client's
# public card, not a person's; a request names a client, never a person;
# a session, a code and a connection name a person of the address book by
# the product's id alone.
#
# The sign-in on its page (app/oauth/signin.py, O-6b) finds the person in
# the address book and keeps a session; the sign-ins themselves are
# app/login's, called as they are.
# The consent (app/oauth/consent.py, O-7) shows the rights to grant and
# gives the code of authorization. The tokens (app/oauth/tokens.py, O-8)
# exchange the code for a connection and its tokens, refresh and revoke
# it; the access tokens are signed by the keys of app/oauth/keys.py. The
# product sees the live connections of a person and the worker purges the
# dead and the long revoked ones (app/oauth/connections.py, O-9).
#
# Rank 3 of the package graph (app/__init__.py): it imports core, the
# profile (rank 1), login and audience (rank 2).
# =============================================================================
