"""S6: SQS consumer that applies each event's ledger effect once. Not implemented yet.

The message is thin (ADR 0001, decision 6): the worker reads the inbox row by id and takes
provider and event_id from it, not from the message.
"""
