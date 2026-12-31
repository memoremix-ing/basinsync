[auth-protocol]: <../auth-protocol.md>
[grant]: <grant.md>
[sha384]: <sha384.md>

# API key

A secret that a client, usually another service, presents with each connection or
request. The server stores only a hash of its *SHA-384*[~][sha384], and the key's
*grants*[~][grant] say what it may do. See the *authorization protocol*[~][auth-protocol].
