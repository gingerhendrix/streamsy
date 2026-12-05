export interface Position {
  readonly generation: number;
  readonly lsn: string;
  readonly phase: 0 | 1;
  readonly page?: number;
}

export const lsnValue = (lsn: string): bigint => {
  if (!/^[0-9a-f]{1,8}\/[0-9a-f]{1,8}$/i.test(lsn)) throw new RangeError("Invalid Postgres LSN");
  const [high, low] = lsn.split("/");

  return (BigInt(`0x${high}`) << 32n) | BigInt(`0x${low}`);
};

const hex = (value: number, width: number) => {
  if (!Number.isSafeInteger(value) || value < 0 || value >= 16 ** width)
    throw new RangeError("Source position overflow");

  return value.toString(16).padStart(width, "0");
};

/**
 * A source position. It is the `Stream-Seq` of the append and the prefix of the default txid
 * `<position>:<index>` of each change in it.
 */
export const encodePosition = (position: Position): string =>
  `${hex(position.generation, 6)}-${lsnValue(position.lsn).toString(16).padStart(16, "0")}-${position.phase}-${hex(position.page ?? 0, 8)}`;

/** An LSN as 16 lowercase hex digits, the form of frontier offsets and `Status.lsn`. */
export const lsnHex = (lsn: string) => lsnValue(lsn).toString(16).padStart(16, "0");
