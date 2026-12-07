# Archive signatures pair ECDSA P-384 with ML-DSA-87

This extends [ADR 0001](0001-signed-archive-merkle-chain.md). The archive is
still a chain of signed objects, but an object can now be signed with a hybrid
`ML-DSA-87-ES384` key: a composite of ML-DSA-87 and ECDSA P-384 that only
verifies if both halves do. Objects signed before the cutover keep their ECDSA
signatures, and the chain that continues past the cutover vouches for them.

## Why

The archive is meant to prove what the repository held, for decades, and it is
a chain. That makes it the signature in the platform most exposed to a quantum
computer that breaks ECDSA: an attacker needs no access today, only the public
keys and patience. A hybrid signature holds as long as either family does, so we
don't have to trust ML-DSA's short history to stop trusting ECDSA's long future.

## What was decided

- **The construction is Composite ML-DSA as the IETF LAMPS draft defines it**
  (`draft-ietf-lamps-pq-composite-sigs`), in `github.com/ttab/hybridsig`, which
  elephant-distribution's transparency log shares. Not a construction of our
  own: it binds the two halves, so neither can be lifted out and used alone.
  ML-DSA-87 rather than 65 because the signer is a server and the only cost is
  size.
- **A hybrid signature string has five segments,
  `v1.ML-DSA-87-ES384.<kid>.<digest>.<signature>`**, with a SHA-384 digest. The
  version keeps its meaning, what was hashed, and the suite says how. The
  four-segment strings are unchanged, so a verifier that predates this rejects a
  hybrid string on its segment count rather than misreading it.
- **What is signed is the string itself, minus the signature: the ref.** A
  classical signature covers only the digest. A hybrid one covers the version,
  suite and key ID too.
- **A field that names another signature holds its ref.** For a classical
  signature that is the whole string, so an object written after the cutover
  embeds its classical parent's signature exactly as before. For a hybrid one it
  leaves out 6.3 kB of signature that adds nothing: the link is the digest.
- **The signature moves out of the object metadata into a sidecar object**,
  `<object key>.<digest>.sig`, and the metadata keeps the ref. Nobody wanted a
  second object. S3 allows 2 kB of user metadata and the signature is 6.4 kB,
  and an envelope around the object would have changed the format for every
  reader, classical objects included.
- **The cutover is a key rotation.** The kind of signature follows the type of
  the current key. `--hybrid-archive-signatures` makes the next key a hybrid
  one and treats an EC key as due for replacement; the hybrid key then gets the
  usual two-day heads-up before it signs anything.

## Consequences

- **Verifiers have to be deployed before signers.** A verifier that only knows
  the classical format fails on a hybrid object. That is why this shipped as two
  releases, and why the setting is off by default.
- **Forging the classical history beneath a hybrid link takes a SHA-256 second
  preimage, not an ECDSA break.** The hybrid signature covers the object's
  digest, the object contains its parent's ref, and a classical ref contains the
  parent's digest. The eventlog chain names the signature of every version and
  status, so once it continues with hybrid signatures it covers every classical
  object before the cutover, not only documents that get a new version.
- **This does not make an old EC key stop verifying.** A classical object that
  nothing in the hybrid chain names, dated inside an EC key's validity window,
  still verifies on its own. What protects against a forged one is the chain,
  so verify the chain, not single objects.
- **A signed write is two puts and a verified read is two gets.** The sidecar is
  written first, and an object is never written if its sidecar could not be.
- **Signatures are 6.4 kB wherever a whole one is kept**: the sidecar, the
  `signature` columns in Postgres, and `signatures.txt` in the batch zips, where
  they do not compress. A 1k batch grows by about 6 MB.
- **There is no way back through the setting.** Once a hybrid key exists, new
  keys are hybrid whatever the setting says. Going back would mean a release
  that says so.
- Composite ML-DSA is an IETF draft in the RFC Editor queue, not an RFC. If a
  label changed before publication the suite name in our strings would be the
  old one, and a new suite would be added beside it.
