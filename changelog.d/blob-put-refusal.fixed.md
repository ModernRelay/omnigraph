- The server now confirms that a Blob PUT that timed out while receiving
  the body changed nothing. If the reply was lost, check commit history
  before retrying.
