// Where each partition's next batch should start, so the connector knows when to commit a start position. kafkajs keeps
// a position it looked up itself (START_FROM for a partition with no committed offset, or a reset after
// OFFSET_OUT_OF_RANGE) in memory only, and looks it up again after a restart or a rebalance: records it fetched and could
// not deliver would be skipped. So the position a batch was fetched from is committed, before anything of it is sent,
// whenever it is not where the last batch ended: the first batch after a group join, or a position kafkajs moved itself.
export class StartPositions {
  #next = new Map(); // "topic/partition" -> offset the next batch should start at

  needsCommit(tp, firstOffset) {
    return this.#next.get(tp) !== String(firstOffset);
  }

  committed(tp, offset) {
    this.#next.set(tp, String(offset));
  }

  done(tp, lastOffset) {
    this.#next.set(tp, (BigInt(lastOffset) + 1n).toString());
  }

  clear() {
    this.#next.clear();
  }
}
