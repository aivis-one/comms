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
# Nothing here is wired to a route yet: the hosts come in as an argument;
# the authorization endpoint of comms-auth (app/auth.py) will pass them.
# comms keeps no personal data here -- a client's document is the client's
# public card, not a person's.
#
# Rank 3 of the package graph (app/__init__.py): it imports core only
# today, and the later parts of the door may go down to audience and
# login (rank 2).
# =============================================================================
