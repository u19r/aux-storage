const restate = require('@restatedev/restate-sdk');

const service = restate.service({
  name: 'FrozenService',
  handlers: {
    echo: async (ctx, input) => input,
    sleep: async (ctx, input) => {
      await ctx.sleep(1000);
      return input;
    },
    chain: async (ctx, depth) => {
      if (depth === 0) return 0;
      return 1 + await ctx.serviceClient(service).chain(depth - 1);
    },
    fanout: async (ctx, input) => restate.RestatePromise.all(
      Array.from({ length: 10 }, () => ctx.serviceClient(service).echo(input))
    ),
    callback: async (ctx, input) => {
      const callback = ctx.awakeable();
      // The Aux fixture uses a fresh loopback port per provider.
      const base = `http://127.0.0.1:${input.auxPort}/baseline`;
      const value = input.value;
      const captures = await ctx.run(async () => {
        const requests = [];
        for (let attempt = 0; attempt < 2; attempt++) {
          const url = `${base}/restate/a/${callback.id}/resolve`;
          const response = await fetch(url, {
            method: 'POST',
            headers: { 'content-type': 'application/json' },
            body: JSON.stringify(value),
          });
          requests.push({
            url, method: 'POST', body: value, status: response.status,
            responseHeaders: Object.fromEntries(response.headers),
            responseBody: await response.text(),
          });
        }
        return requests;
      });
      return { value: await callback.promise, captures };
    },
  },
});

const object = restate.object({
  name: 'FrozenObject',
  handlers: {
    increment: async (ctx) => {
      const count = (await ctx.get('count') || 0) + 1;
      ctx.set('count', count);
      return count;
    },
  },
});

const workflow = restate.workflow({
  name: 'FrozenWorkflow',
  handlers: {
    run: async (ctx) => ctx.promise('value'),
    resolve: restate.handlers.workflow.shared(async (ctx, input) => {
      await ctx.promise('value').resolve(input);
      return input;
    }),
  },
});

const services = [service, object, workflow];
const port = Number(process.env.FROZEN_PORT || 9085);
const { createEndpointHandler } = require('@restatedev/restate-sdk/node');
const bidirectional = process.env.FROZEN_HTTP_11 !== '1';
const http = require(bidirectional ? 'node:http2' : 'node:http');
http.createServer(createEndpointHandler({ services, bidirectional })).listen(port, '127.0.0.1');
