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
import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import { messageIdFn, sensorsSocialMessageId } from '../src/message-id.js';

// Vendored from Robonomics/connectivity-protocol transport/pubsub/message-id-v1.json
// (master @ 91bdc4b, PR #32).
interface Vector {
  id: string;
  topic: string;
  topic_length_be_hex: string;
  payload_hex: string;
  expected_digest_hex: string;
}

const fixture = JSON.parse(
  readFileSync(
    new URL('./fixtures/message-id-v1.json', import.meta.url),
    'utf8'
  )
) as { domain_hex: string; content_vectors: Vector[] };

const vectors = new Map(fixture.content_vectors.map((v) => [v.id, v]));

function digestHex(vector: Vector): string {
  return Buffer.from(
    sensorsSocialMessageId(vector.topic, Buffer.from(vector.payload_hex, 'hex'))
  ).toString('hex');
}

function vector(id: string): Vector {
  const found = vectors.get(id);
  if (!found) throw new Error(`missing vector ${id}`);
  return found;
}

describe('GossipSub message ID v1', () => {
  it('uses the specified domain separator', () => {
    expect(fixture.domain_hex).toBe(
      Buffer.from('sensors.social/msgid/v1\0').toString('hex')
    );
  });

  it.each(fixture.content_vectors.map((v) => [v.id, v] as const))(
    'matches shared vector %s',
    (_id, v) => {
      expect(Buffer.byteLength(v.topic, 'utf8')).toBe(
        Number.parseInt(v.topic_length_be_hex, 16)
      );
      expect(digestHex(v)).toBe(v.expected_digest_hex);
      expect(
        sensorsSocialMessageId(v.topic, Buffer.from(v.payload_hex, 'hex'))
      ).toHaveLength(32);
    }
  );

  it('gives identical IDs to primary and fallback publications', () => {
    expect(digestHex(vector('signed-envelope-primary'))).toBe(
      digestHex(vector('signed-envelope-fallback'))
    );
  });

  it.each([
    ['binary', 'different-topic'],
    ['binary', 'different-payload'],
    ['raw-json-spaced', 'raw-json-compact'],
  ])('gives different IDs to %s and %s', (a, b) => {
    expect(digestHex(vector(a))).not.toBe(digestHex(vector(b)));
  });

  it('messageIdFn hashes the exact wire topic and raw data', () => {
    const v = vector('signed-envelope-primary');
    const id = messageIdFn({
      topic: v.topic,
      data: Buffer.from(v.payload_hex, 'hex'),
    });
    expect(Buffer.from(id).toString('hex')).toBe(v.expected_digest_hex);
  });
});
