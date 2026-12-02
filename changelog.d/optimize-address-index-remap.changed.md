- Compaction preserves B-tree coverage by remapping index entries when it moves
  their rows. The optimize index-row ceiling now counts this work before any
  fragment or index files are rewritten.
