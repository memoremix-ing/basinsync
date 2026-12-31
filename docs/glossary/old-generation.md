[heap]: <heap.md>
[node]: <node.md>
[object-keys]: <../object-keys.md>
[retainer]: <retainer.md>
[revision]: <revision.md>
[young-generation]: <young-generation.md>

# Old generation

The *Heap's*[~][heap] promoted *node*[~][node] keyspace; its *object keys*[~][object-keys]
preserve the id and *revision*[~][revision] used for upload. When its last *retainer*[~][retainer]
goes, reclaim it as in the *young generation*[~][young-generation].
