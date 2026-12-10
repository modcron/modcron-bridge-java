# Noise test vectors

The `Noise_XX_25519_ChaChaPoly_SHA256` vectors, taken unchanged from two published sets:

- `xx-cacophony.json`: from `vectors/cacophony.txt` of the cacophony project
  (https://github.com/haskell-cryptography/cacophony), released into the public domain.
- `xx-snow.json`: from `tests/vectors/snow.txt` of the snow project (https://github.com/mcginty/snow),
  licensed Apache-2.0 or MIT.

Messages alternate between initiator and responder, starting with the initiator; the first three are the handshake.
