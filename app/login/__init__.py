# =============================================================================
# COMMS Service -- the sign-in module (the options `login`, v4.2, and
# `login_email`, v4.4)
# =============================================================================
#
# The sign-in through Telegram a product asks comms for: comms records an
# attempt and hands the browser's way to Telegram (app/login/attempts.py,
# app/api/login.py); the attempt is taken once. Switched by LOGIN_ENABLED
# (app/core/modules.py); with it off no route of the module exists. comms
# keeps no personal data of a sign-in through Telegram.
#
# The sign-in by a code sent by e-mail (app/login/codes.py): comms makes
# an attempt and its code, checks the code, and proves that the person
# holds the mailbox. Switched by LOGIN_EMAIL_ENABLED. It keeps the
# address as it was entered while the attempt is open -- erased when the
# attempt is taken or dies, the row deleted after 24 hours -- and keyed
# fingerprints for the limits.
#
# Either way comms decides nothing for a product: whom it lets in is the
# product's.
#
# Rank 2 of the package graph (app/__init__.py): it imports core only.
# =============================================================================
