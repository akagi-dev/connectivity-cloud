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
import {
  TELEMETRY_TOPICS,
  TelemetryBatchedPayloadSchema,
  EnvelopeSchema,
} from '@scp/core';
import { create, toBinary } from '@bufbuild/protobuf';
import type { ApiPromise } from '@polkadot/api';
import type { Consumer, Producer } from '@platformatic/kafka';
import { describe, expect, it, vi } from 'vitest';
import { createBlockchainAnchorService } from '../src/index.js';
import type { BlockchainAnchorConfig } from '../src/config.js';
import { aliceSigner } from './signer.js';

function testConfig(
  overrides: Partial<BlockchainAnchorConfig> = {}
): BlockchainAnchorConfig {
  return {
    kafkaBrokers: ['localhost:9092'],
    consumerGroupId: 'blockchain-anchor-v1',
    substrateWsUrl: 'ws://localhost:9944',
    signer: aliceSigner,
    nodeId: 0,
    healthPort: 3053,
    maxPayloadBytes: 8192,
    source: 'blockchain-anchor',
    ...overrides,
  };
}

interface FakeMessage {
  topic: string;
  partition: number;
  offset: bigint;
  value: Buffer | null;
}

describe('blockchain-anchor resilience', () => {
  const record = (): FakeMessage =>
    createBatchedMessage('evt', 'batch', Buffer.from('payload'), 3, 7n);

  function setup(
    messages: FakeMessage[],
    options: {
      query?: () => Promise<unknown>;
      submit?: (callback: (result: any) => void) => Promise<() => void>;
      send?: () => Promise<void>;
      endStream?: boolean;
      port?: number;
    } = {}
  ) {
    const commits: bigint[] = [];
    const sent: any[] = [];
    const submit = vi.fn(options.submit ?? (() => Promise.resolve(() => {})));
    let closeStream!: () => void;
    const closed = new Promise<void>((resolve) => {
      closeStream = resolve;
    });
    const consumer = {
      async consume() {
        return (async function* () {
          yield* messages;
          if (!options.endStream) await closed;
        })();
      },
      async commit({ offsets }: { offsets: { offset: bigint }[] }) {
        commits.push(...offsets.map((offset) => offset.offset));
      },
      async close() {
        closeStream();
      },
    } as unknown as Consumer;
    const producer = {
      async send({ messages }: { messages: any[] }) {
        sent.push(...messages);
        await options.send?.();
      },
      async close() {},
    } as unknown as Producer;
    const api = {
      query: {
        cps: {
          payload: options.query ?? (async () => ({ isSome: false })),
        },
      },
      async at() {
        return { query: api.query };
      },
      tx: {
        cps: {
          setPayload: () => ({
            signAndSend: (_signer: unknown, callback: (result: any) => void) =>
              submit(callback),
          }),
        },
      },
      events: {},
      rpc: {
        chain: {
          getFinalizedHead: async () => '0xfinalized',
          getHeader: async () => {
            throw new Error('unavailable');
          },
        },
      },
      async disconnect() {},
    } as unknown as ApiPromise;
    const recover = vi.fn();
    const service = createBlockchainAnchorService(
      testConfig({
        finalizationTimeoutMs: 30,
        healthPort: options.port ?? 3053,
      }),
      {
        createConsumer: () => consumer,
        createProducer: () => producer,
        createApi: async () => api,
        onConsumerFailure: recover,
        ...(options.port === undefined
          ? {
              createHealthServer: () =>
                ({
                  close(callback: () => void) {
                    callback();
                  },
                }) as unknown as import('node:http').Server,
            }
          : {}),
      }
    );
    return { service, commits, sent, submit, recover, api };
  }

  it('fails closed on a storage RPC error', async () => {
    const test = setup([record()], {
      query: async () => {
        throw new Error('RPC unavailable');
      },
    });
    await test.service.start();
    await vi.waitFor(() => expect(test.recover).toHaveBeenCalledOnce());
    expect(test.submit).not.toHaveBeenCalled();
    expect(test.commits).toEqual([]);
    await test.service.stop();
  });

  it('changes readiness on loop rejection without affecting liveness', async () => {
    let fail!: (error: Error) => void;
    const query = new Promise<unknown>((_resolve, reject) => {
      fail = reject;
    });
    const test = setup([record()], { query: () => query, port: 39054 });
    await test.service.start();
    try {
      await vi.waitFor(async () =>
        expect((await fetch('http://127.0.0.1:39054/ready')).status).toBe(200)
      );
      fail(new Error('RPC unavailable'));
      await vi.waitFor(() => expect(test.recover).toHaveBeenCalledOnce());
      expect((await fetch('http://127.0.0.1:39054/ready')).status).toBe(503);
      expect((await fetch('http://127.0.0.1:39054/health')).status).toBe(200);
      expect(test.commits).toEqual([]);
    } finally {
      await test.service.stop();
    }
  });

  it('checks finalized state rather than a matching unfinalized best block', async () => {
    const test = setup([record()], {
      submit: async (callback) => {
        callback({
          status: {
            type: 'Finalized',
            isFinalized: true,
            asFinalized: { toString: () => '0x1' },
          },
          isError: false,
          events: [],
        });
        return () => {};
      },
    });
    const bestQuery = vi.fn(async () => ({
      isSome: true,
      unwrap: () => ({ toU8a: () => Buffer.from('payload') }),
    }));
    const finalizedQuery = vi.fn(async () => ({ isSome: false }));
    (test.api.query as any).cps.payload = bestQuery;
    const at = vi.fn(async () => ({
      query: { cps: { payload: finalizedQuery } },
    }));
    (test.api as any).at = at;
    await test.service.start();
    await vi.waitFor(() => expect(test.commits).toEqual([8n]));
    expect(at).toHaveBeenCalledWith('0xfinalized');
    expect(bestQuery).not.toHaveBeenCalled();
    expect(finalizedQuery).toHaveBeenCalledWith(0);
    expect(test.submit).toHaveBeenCalledOnce();
    await test.service.stop();
  });

  it('rejects startup if the storage query is unavailable', async () => {
    const test = setup([]);
    (test.api.query as any).cps = {};
    await expect(test.service.start()).rejects.toThrow('cps.payload');
  });

  it.each([
    ['null', null, 'NULL_VALUE'],
    ['malformed envelope', Buffer.from([0xff]), 'MALFORMED_ENVELOPE'],
    [
      'unexpected event',
      Buffer.from(
        toBinary(EnvelopeSchema, create(EnvelopeSchema, { eventType: 'other' }))
      ),
      'UNEXPECTED_EVENT_TYPE',
    ],
    [
      'malformed payload',
      Buffer.from(
        toBinary(
          EnvelopeSchema,
          create(EnvelopeSchema, {
            eventType: TELEMETRY_TOPICS.BATCHED,
            payload: new Uint8Array([0xff]),
          })
        )
      ),
      'MALFORMED_ENVELOPE',
    ],
    [
      'empty payload',
      Buffer.from(
        toBinary(
          EnvelopeSchema,
          create(EnvelopeSchema, { eventType: TELEMETRY_TOPICS.BATCHED })
        )
      ),
      'MALFORMED_ENVELOPE',
    ],
  ])('routes %s to DLQ before committing', async (_label, value, reason) => {
    let confirm!: () => void;
    const published = new Promise<void>((resolve) => {
      confirm = resolve;
    });
    const test = setup([{ ...record(), value }], { send: () => published });
    await test.service.start();
    await vi.waitFor(() => expect(test.sent).toHaveLength(1));
    expect(test.commits).toEqual([]);
    expect(test.sent[0]).toMatchObject({
      topic: TELEMETRY_TOPICS.DLQ,
      value: value ?? Buffer.alloc(0),
      headers: {
        source_topic: Buffer.from(TELEMETRY_TOPICS.BATCHED),
        source_partition: Buffer.from('3'),
        source_offset: Buffer.from('7'),
        source_service: Buffer.from('blockchain-anchor'),
        reason: Buffer.from(reason),
      },
    });
    if (value === null) {
      expect(test.sent[0].headers.source_value_null.toString()).toBe('true');
    }
    confirm();
    await vi.waitFor(() => expect(test.commits).toEqual([8n]));
    expect(test.submit).not.toHaveBeenCalled();
    await test.service.stop();
  });

  it('does not commit when DLQ publication fails', async () => {
    const test = setup([{ ...record(), value: null }], {
      send: async () => {
        throw new Error('DLQ unavailable');
      },
    });
    await test.service.start();
    await vi.waitFor(() => expect(test.recover).toHaveBeenCalledOnce());
    expect(test.commits).toEqual([]);
    await test.service.stop();
  });

  it('times out and unsubscribes even when the subscription arrives late', async () => {
    let release!: (unsubscribe: () => void) => void;
    const unsubscribe = vi.fn();
    const test = setup([record()], {
      submit: () =>
        new Promise((resolve) => {
          release = resolve;
        }),
    });
    await test.service.start();
    await vi.waitFor(() => expect(test.recover).toHaveBeenCalledOnce());
    expect(test.commits).toEqual([]);
    release(unsubscribe);
    await vi.waitFor(() => expect(unsubscribe).toHaveBeenCalledOnce());
    await test.service.stop();
  });

  it('unsubscribes an established subscription on timeout', async () => {
    const unsubscribe = vi.fn();
    const test = setup([record()], {
      submit: async () => unsubscribe,
    });
    await test.service.start();
    await vi.waitFor(() => expect(test.recover).toHaveBeenCalledOnce());
    expect(unsubscribe).toHaveBeenCalledOnce();
    expect(test.commits).toEqual([]);
    await test.service.stop();
  });

  it.each(['finalized', 'error'])(
    'unsubscribes when callback reports %s before subscription resolves',
    async (kind) => {
      const unsubscribe = vi.fn();
      const test = setup([record()], {
        submit: async (callback) => {
          callback({
            status: {
              type: kind,
              isFinalized: kind === 'finalized',
              asFinalized: { toString: () => '0x1' },
            },
            isError: kind === 'error',
            events: [],
          });
          return unsubscribe;
        },
      });
      await test.service.start();
      await vi.waitFor(() => expect(unsubscribe).toHaveBeenCalledOnce());
      await vi.waitFor(() =>
        expect(
          kind === 'finalized' ? test.commits : test.recover.mock.calls
        ).toHaveLength(1)
      );
      await test.service.stop();
    }
  );

  it.each(['throw', 'reject'])(
    'fails without committing on signAndSend %s',
    async (kind) => {
      const test = setup([record()], {
        submit: () => {
          if (kind === 'throw') throw new Error('submission failed');
          return Promise.reject(new Error('submission failed'));
        },
      });
      await test.service.start();
      await vi.waitFor(() => expect(test.recover).toHaveBeenCalledOnce());
      expect(test.commits).toEqual([]);
      await test.service.stop();
    }
  );

  it('marks readiness failed and triggers recovery on unexpected stream completion while health remains live', async () => {
    const test = setup([], { endStream: true, port: 39053 });
    await test.service.start();
    await vi.waitFor(() => expect(test.recover).toHaveBeenCalledOnce());
    await vi.waitFor(async () =>
      expect((await fetch('http://127.0.0.1:39053/ready')).status).toBe(503)
    );
    const ready = await fetch('http://127.0.0.1:39053/ready');
    expect(await ready.json()).toEqual({
      status: 'unavailable',
      consumer: 'failed',
    });
    expect((await fetch('http://127.0.0.1:39053/health')).status).toBe(200);
    await test.service.stop();
  });
});

function createBatchedMessage(
  eventId: string,
  batchId: string,
  payload: Uint8Array,
  partition: number,
  offset: bigint
): FakeMessage {
  const batchedPayload = create(TelemetryBatchedPayloadSchema, {
    batchId,
    payload,
    eventCount: 5,
    sensorIds: [Buffer.alloc(32, 1)],
    uncompressedSize: payload.length * 2,
    compressedSize: payload.length,
    payloadHash: Buffer.alloc(32, 3),
  });
  const envelope = create(EnvelopeSchema, {
    eventId,
    eventType: TELEMETRY_TOPICS.BATCHED,
    eventVersion: '1.0.0',
    occurredAt: '2026-01-01T00:00:00Z',
    source: 'batcher',
    payload: toBinary(TelemetryBatchedPayloadSchema, batchedPayload),
  });

  return {
    topic: TELEMETRY_TOPICS.BATCHED,
    partition,
    offset,
    value: Buffer.from(toBinary(EnvelopeSchema, envelope)),
  };
}

/**
 * A fake consumer that yields the given messages and then keeps the stream
 * open until `close()` is called.
 */
function createFakeConsumer(messages: FakeMessage[]): {
  consumer: Consumer;
  commits: { partition: number; offset: bigint }[];
} {
  let releaseClose!: () => void;
  const closed = new Promise<void>((resolve) => {
    releaseClose = resolve;
  });
  const commits: { partition: number; offset: bigint }[] = [];

  const fake = {
    async consume() {
      return (async function* () {
        for (const message of messages) {
          yield message;
        }
        await closed;
      })();
    },
    async commit({
      offsets,
    }: {
      offsets: { partition: number; offset: bigint }[];
    }) {
      for (const o of offsets) {
        commits.push({ partition: o.partition, offset: o.offset });
      }
    },
    async close() {
      releaseClose();
    },
  };

  return { consumer: fake as unknown as Consumer, commits };
}

/** A fake ApiPromise whose extrinsic submission always fails. */
function createFailingApi(): ApiPromise {
  const api = {
    isReady: Promise.resolve(),
    query: {
      cps: {
        async payload(_nodeId: number) {
          return { isEmpty: true, isSome: false };
        },
      },
    },
    rpc: {
      chain: {
        async getFinalizedHead() {
          return '0xfinalized';
        },
      },
    },
    async at() {
      return { query: api.query };
    },
    tx: {
      cps: {
        setPayload(_nodeId: number, _payload: number[]) {
          return {
            signAndSend(
              _account: unknown,
              callback: (result: unknown) => void
            ) {
              queueMicrotask(() => {
                callback({
                  status: { type: 'Invalid' },
                  isFinalized: false,
                  isError: true,
                  events: [],
                });
              });
              return Promise.resolve(() => {});
            },
          };
        },
      },
    },
    events: {},
    async disconnect() {},
  } as unknown as ApiPromise;
  return api;
}

describe('blockchain-anchor anchor failure handling', () => {
  it('does not commit a later offset when an earlier anchor attempt fails', async () => {
    const payloadA = Buffer.from('compressed-batch-bytes-a');
    const payloadB = Buffer.from('compressed-batch-bytes-b');

    // Two distinct batches on the same partition; the first anchor attempt
    // fails permanently in this fake. A prior bug continued the consume loop
    // and let the second message's commit silently advance past the first
    // (unretried) offset.
    const messages = [
      createBatchedMessage('evt-a', 'batch-a', payloadA, 0, 0n),
      createBatchedMessage('evt-b', 'batch-b', payloadB, 0, 1n),
    ];

    const { consumer, commits } = createFakeConsumer(messages);
    const api = createFailingApi();

    const service = createBlockchainAnchorService(testConfig(), {
      createConsumer: () => consumer,
      createApi: () => Promise.resolve(api),
      createHealthServer: () =>
        ({
          close(callback: (error?: Error) => void) {
            callback();
          },
        }) as unknown as import('node:http').Server,
    });

    // The anchor failure intentionally propagates out of the internal run
    // loop (so the process can crash and be restarted by the orchestrator,
    // resuming from the last committed offset). Swallow that expected
    // rejection here rather than letting it surface as an unhandled one -
    // the assertions below directly verify the resulting behavior.
    const onUnhandledRejection = (): void => {};
    process.on('unhandledRejection', onUnhandledRejection);

    try {
      await service.start();
      await new Promise((resolve) => setTimeout(resolve, 50));
      await service.stop();
    } finally {
      process.off('unhandledRejection', onUnhandledRejection);
    }

    // Neither offset is committed: the first anchor failure must stop
    // processing rather than let the second message's commit skip past it.
    expect(commits).toEqual([]);

    const metrics = service.getMetrics();
    expect(metrics.failed).toBe(1);
    expect(metrics.anchored).toBe(0);
    // Only the first message was consumed before processing halted.
    expect(metrics.consumed).toBe(1);
  });
});
