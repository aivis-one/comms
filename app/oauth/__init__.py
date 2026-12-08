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
# public card, not a person's, and a request names a client, never a
# person.
#
# Rank 3 of the package graph (app/__init__.py): it imports core and the
# profile (rank 1) today, and the later parts of the door may go down to
# audience and login (rank 2).
# =============================================================================
