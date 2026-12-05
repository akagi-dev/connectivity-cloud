/**
 * Copyright 2026 Robonomics Network
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
import { createHash } from 'node:crypto';

const MESSAGE_ID_DOMAIN = Buffer.from('sensors.social/msgid/v1\0', 'utf8');
const MAX_TOPIC_BYTES = 0xffffffff;

/**
 * Compute the GossipSub Message ID v1: the full 32-byte
 * SHA-256(domain || u32be(topic utf8 length) || topic || payload).
 * The payload is hashed as raw bytes; peer and sequence number are excluded
 * so identical envelopes share an ID across publishers.
 */
export function sensorsSocialMessageId(
  topic: string,
  payload: Uint8Array
): Uint8Array {
  const topicBytes = Buffer.from(topic, 'utf8');
  if (topicBytes.length > MAX_TOPIC_BYTES) {
    throw new RangeError('GossipSub topic too long for message ID v1');
  }
  const topicLength = Buffer.alloc(4);
  topicLength.writeUInt32BE(topicBytes.length);
  return new Uint8Array(
    createHash('sha256')
      .update(MESSAGE_ID_DOMAIN)
      .update(topicLength)
      .update(topicBytes)
      .update(payload)
      .digest()
  );
}

/** GossipSub `msgIdFn` implementing Message ID v1 for every topic. */
export function messageIdFn(message: {
  topic: string;
  data: Uint8Array;
}): Uint8Array {
  return sensorsSocialMessageId(message.topic, message.data);
}
