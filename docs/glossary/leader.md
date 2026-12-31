[conditional-write]: <conditional-write.md>
[follower]: <follower.md>
[reservoir]: <reservoir.md>

# Leader

A server able to win a *Reservoir's*[~][reservoir] next expected
*conditional write*[~][conditional-write]. Nothing else confers the role, so
several servers may each act as leader until one loses and becomes a
*follower*[~][follower].
