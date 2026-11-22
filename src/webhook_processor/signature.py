"""S2: HMAC-SHA256 webhook signature verification with replay protection."""

# Header format (Stripe-style, you may change it but write the ADR line):
#     Stripe-Signature: t=<unix_seconds>,v1=<hex>[,v1=<hex>]
# Signed string:  f"{t}.".encode() + raw_body        (timestamp is INSIDE the signature,
#                                                     otherwise an attacker can replay a
#                                                     captured body with a fresh timestamp)
#
# class SignatureError(Exception): ...
#   class MalformedSignature(SignatureError)   # header missing/unparseable -> 401
#   class StaleTimestamp(SignatureError)       # |now - t| > tolerance      -> 401
#   class SignatureMismatch(SignatureError)    # no v1 matches any secret   -> 401
#   (all three return the SAME 401 body to the caller; the distinction is for logs/metrics.
#    Why must the response not reveal which check failed?)
#
# def verify_signature(raw_body: bytes, header: str | None, secrets: Sequence[str],
#                      now: int, tolerance: int) -> None:
#     """Raise SignatureError, or return None on success. Pure function: `now` is a
#     parameter so tests need no clock mocking."""
#
#     1. header None/empty            -> MalformedSignature
#     2. parse into t:int and list of v1 hex strings; any garbage -> MalformedSignature
#     3. if abs(now - t) > tolerance  -> StaleTimestamp
#     4. for each secret (current + previous, rotation window):
#            expected = hmac.new(secret.encode(), f"{t}.".encode() + raw_body, sha256).hexdigest()
#            for each candidate v1:
#                if hmac.compare_digest(expected, candidate): return
#        # compare_digest, NOT ==. Write down in a comment what == leaks and how.
#        # Do not early-exit between candidates in a way that depends on which one is wrong.
#     5. raise SignatureMismatch
#
# Tests you owe (tests/unit/test_signature.py): valid; wrong secret; tampered body by one
# byte; timestamp just inside and just outside tolerance; future timestamp; malformed header
# variants; rotation (signed with previous secret passes); duplicate v1 values.
