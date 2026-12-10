import OpenAI, { StreamIncompleteError } from 'openai';
import { ResponseStream } from 'openai/lib/responses/ResponseStream';
import { ReadableStreamFrom } from 'openai/internal/shims';
import type { Response as APIResponse, ResponseStreamEvent } from 'openai/resources/responses/responses';
import { describe, expect, test } from 'vitest';

const encoder = new TextEncoder();

function baseResponse(overrides: Partial<APIResponse> = {}): APIResponse {
  // SAFETY: This fixture supplies the complete legacy response shape required by the provider contract before applying typed overrides.
  return {
    id: 'resp_stream_integrity',
    object: 'response',
    created_at: 1,
    error: null,
    incomplete_details: null,
    instructions: null,
    metadata: null,
    model: 'gpt-test',
    output: [],
    output_text: '',
    parallel_tool_calls: false,
    status: 'in_progress',
    temperature: null,
    tool_choice: 'auto',
    tools: [],
    top_p: null,
    max_output_tokens: null,
    previous_response_id: null,
    reasoning: { effort: null, summary: null },
    service_tier: null,
    store: true,
    text: { format: { type: 'text' }, verbosity: null },
    truncation: 'disabled',
    usage: null,
    user: null,
    ...overrides,
  } as APIResponse;
}

function messageItem(text: string, status: 'completed' | 'in_progress') {
  return {
    id: 'msg_stream_integrity',
    type: 'message' as const,
    role: 'assistant' as const,
    status,
    content: [{ type: 'output_text' as const, text, annotations: [], logprobs: [] }],
  };
}

function responseEvents(
  deltas: string[],
  { terminal = true }: { terminal?: boolean } = {},
): ResponseStreamEvent[] {
  const text = deltas.join('');
  const events: ResponseStreamEvent[] = [
    {
      type: 'response.created',
      sequence_number: 0,
      response: baseResponse(),
    },
    {
      type: 'response.output_item.added',
      sequence_number: 1,
      output_index: 0,
      item: { ...messageItem('', 'in_progress'), content: [] },
    },
    {
      type: 'response.content_part.added',
      sequence_number: 2,
      output_index: 0,
      content_index: 0,
      item_id: 'msg_stream_integrity',
      part: { type: 'output_text', text: '', annotations: [], logprobs: [] },
    },
  ];
  for (const [index, delta] of deltas.entries()) {
    events.push({
      type: 'response.output_text.delta',
      sequence_number: 3 + index,
      output_index: 0,
      content_index: 0,
      item_id: 'msg_stream_integrity',
      delta,
      logprobs: [],
    });
  }
  if (terminal) {
    const item = messageItem(text, 'completed');
    events.push(
      {
        type: 'response.output_item.done',
        sequence_number: 3 + deltas.length,
        output_index: 0,
        item,
      },
      {
        type: 'response.completed',
        sequence_number: 4 + deltas.length,
        response: baseResponse({
          status: 'completed',
          output: [item],
          output_text: text,
        }),
      },
    );
  }
  return events;
}

function sse(events: ResponseStreamEvent[], sentinel = true): string {
  return (
    events.map((event) => `data: ${JSON.stringify(event)}\n\n`).join('') +
    (sentinel ? 'data: [DONE]\n\n' : '')
  );
}

function sseResponse(events: ResponseStreamEvent[], sentinel = true): Response {
  return new Response(sse(events, sentinel), {
    headers: { 'content-type': 'text/event-stream' },
  });
}

function interruptedResponse(events: ResponseStreamEvent[]): Response {
  let sent = false;
  const body = new ReadableStream<Uint8Array>({
    pull(controller) {
      if (!sent) {
        sent = true;
        controller.enqueue(encoder.encode(sse(events, false)));
        return;
      }
      controller.error(new TypeError('terminated'));
    },
  });
  return new Response(body, { headers: { 'content-type': 'text/event-stream' } });
}

function terminalThenErrorResponse(events: ResponseStreamEvent[]): Response {
  let sent = false;
  const body = new ReadableStream<Uint8Array>({
    pull(controller) {
      if (!sent) {
        sent = true;
        controller.enqueue(encoder.encode(sse(events, false)));
        return;
      }
      controller.error(new TypeError('socket reset after terminal event'));
    },
  });
  return new Response(body, { headers: { 'content-type': 'text/event-stream' } });
}

async function collect(source: AsyncIterable<unknown>): Promise<unknown[]> {
  const values: unknown[] = [];
  for await (const value of source) {
    values.push(value);
  }
  return values;
}

describe('Responses stream integrity', () => {
  test('rejects a clean EOF without a terminal lifecycle event', async () => {
    const client = new OpenAI({
      apiKey: 'synthetic',
      maxRetries: 0,
      fetch: async () => sseResponse(responseEvents(['half a sentence'], { terminal: false })),
    });

    await expect(
      client.responses.stream({ model: 'gpt-test', input: 'hello' }).finalResponse(),
    ).rejects.toBeInstanceOf(StreamIncompleteError);
  });

  test('rejects a stream that carries [DONE] but is missing the terminal frame', async () => {
    const client = new OpenAI({
      apiKey: 'synthetic',
      maxRetries: 0,
      fetch: async () => sseResponse(responseEvents(['half a sentence'], { terminal: false })),
    });
    const stream = await client.responses.create({
      model: 'gpt-test',
      input: 'hello',
      stream: true,
    });

    await expect(collect(stream)).rejects.toBeInstanceOf(StreamIncompleteError);
  });

  test('rejects a readable replay without a terminal lifecycle event', async () => {
    const events = responseEvents(['half a sentence'], { terminal: false });
    const readable = ReadableStreamFrom(events.map((event) => encoder.encode(`${JSON.stringify(event)}\n`)));

    await expect(ResponseStream.fromReadableStream(readable).finalResponse()).rejects.toBeInstanceOf(
      StreamIncompleteError,
    );
  });

  test('resumes a body failure by replaying the same response without duplicate events', async () => {
    const partial = responseEvents(['Hello '], { terminal: false });
    const complete = responseEvents(['Hello ', 'world']);
    const requests: { url: string; method: string; idempotencyKey: string | null }[] = [];
    let call = 0;
    const client = new OpenAI({
      apiKey: 'synthetic',
      maxRetries: 1,
      fetch: async (url, init) => {
        const request = new Request(url, init);
        requests.push({
          url: request.url,
          method: request.method,
          idempotencyKey: request.headers.get('idempotency-key'),
        });
        call += 1;
        return call === 1 ? interruptedResponse(partial) : sseResponse(complete);
      },
    });

    const emitted: ResponseStreamEvent['type'][] = [];
    const stream = client.responses
      .stream({ model: 'gpt-test', input: 'hello' })
      .on('event', (event) => emitted.push(event.type));
    const final = await stream.finalResponse();

    expect(final.output_text).toBe('Hello world');
    expect(requests).toHaveLength(2);
    expect(requests[0]).toMatchObject({ method: 'POST' });
    expect(requests[1]).toMatchObject({ method: 'GET' });
    expect(requests[1]?.url).toContain('/responses/resp_stream_integrity');
    expect(requests[0]?.idempotencyKey).toBeTruthy();
    expect(requests[1]?.idempotencyKey).toBe(requests[0]?.idempotencyKey);
    expect(emitted.filter((type) => type === 'response.created')).toHaveLength(1);
    expect(emitted.filter((type) => type === 'response.completed')).toHaveLength(1);
  });

  test('resumes a clean EOF truncation and returns the full accumulated text', async () => {
    const partial = responseEvents(['Hello '], { terminal: false });
    const complete = responseEvents(['Hello ', 'world']);
    let call = 0;
    const client = new OpenAI({
      apiKey: 'synthetic',
      maxRetries: 1,
      fetch: async () => {
        call += 1;
        return call === 1 ? sseResponse(partial) : sseResponse(complete);
      },
    });

    const final = await client.responses.stream({ model: 'gpt-test', input: 'hello' }).finalResponse();
    expect(final.status).toBe('completed');
    expect(final.output_text).toBe('Hello world');
  });

  test('exhausting retries keeps the response incomplete instead of reporting success', async () => {
    const partial = responseEvents(['Hello '], { terminal: false });
    let calls = 0;
    const client = new OpenAI({
      apiKey: 'synthetic',
      maxRetries: 1,
      fetch: async () => {
        calls += 1;
        return sseResponse(partial, false);
      },
    });

    await expect(
      client.responses.stream({ model: 'gpt-test', input: 'hello' }).finalResponse(),
    ).rejects.toBeInstanceOf(StreamIncompleteError);
    expect(calls).toBe(2);
  });

  test('does not retry a socket failure after the terminal event', async () => {
    let calls = 0;
    const client = new OpenAI({
      apiKey: 'synthetic',
      maxRetries: 1,
      fetch: async () => {
        calls += 1;
        return terminalThenErrorResponse(responseEvents(['Hello ', 'world']));
      },
    });

    await expect(
      client.responses.stream({ model: 'gpt-test', input: 'hello' }).finalResponse(),
    ).resolves.toMatchObject({ output_text: 'Hello world', status: 'completed' });
    expect(calls).toBe(1);
  });

  test('reuses one idempotency key when a failure occurs before a response id', async () => {
    const complete = responseEvents(['Hello ', 'world']);
    const keys: (string | null)[] = [];
    let calls = 0;
    const client = new OpenAI({
      apiKey: 'synthetic',
      maxRetries: 1,
      fetch: async (url, init) => {
        const request = new Request(url, init);
        keys.push(request.headers.get('idempotency-key'));
        calls += 1;
        if (calls === 1) {
          return new Response(
            new ReadableStream<Uint8Array>({
              start(controller) {
                controller.error(new TypeError('socket reset before response.created'));
              },
            }),
            { headers: { 'content-type': 'text/event-stream' } },
          );
        }
        return sseResponse(complete);
      },
    });

    await expect(
      client.responses.stream({ model: 'gpt-test', input: 'hello' }).finalResponse(),
    ).resolves.toMatchObject({ output_text: 'Hello world' });
    expect(keys).toHaveLength(2);
    expect(keys[0]).toBeTruthy();
    expect(keys[1]).toBe(keys[0]);
  });

  test.each([1, 7, 128])(
    'produces the same final text when chunks are split every %i bytes',
    async (size) => {
      const wire = encoder.encode(sse(responseEvents(['Hello ', 'world'])));
      const body = new ReadableStream<Uint8Array>({
        start(controller) {
          for (let offset = 0; offset < wire.length; offset += size) {
            controller.enqueue(wire.subarray(offset, offset + size));
          }
          controller.close();
        },
      });
      const client = new OpenAI({
        apiKey: 'synthetic',
        maxRetries: 0,
        fetch: async () => new Response(body, { headers: { 'content-type': 'text/event-stream' } }),
      });

      await expect(
        client.responses.stream({ model: 'gpt-test', input: 'hello' }).finalResponse(),
      ).resolves.toMatchObject({ output_text: 'Hello world', status: 'completed' });
    },
  );
});
