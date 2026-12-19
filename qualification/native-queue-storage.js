import { DurableObject } from 'cloudflare:workers';
import assert from 'node:assert';

export class Seen extends DurableObject {
  gate = Promise.withResolvers();
  async hold() { await this.gate.promise; }
  release() { this.gate.resolve(); }
}
export default {
  async queue(batch, env, ctx) {
    await ctx.exports.Seen.getByName('held').hold();
  },
};

export const storageBounds = {
  async test(ctrl, env, ctx) {
    try {
      const batch = Array.from({ length: 100 }, () => ({ body: 'x', contentType: 'text' }));
      for (let sent = 0; sent < 1_000_000; sent += batch.length) {
        await env.HELD.sendBatch(batch);
        if ((sent + batch.length) % 100_000 === 0) console.log(`Native queued messages: ${sent + batch.length}`);
      }
      assert.equal((await env.HELD.metrics()).backlogCount, 1_000_000);
      await assert.rejects(env.HELD.send('over-capacity', { contentType: 'text' }));
      assert.equal((await env.HELD.metrics()).backlogCount, 1_000_000);
      console.log('Native million-message shard refused overflow without losing accepted messages');
      await env.QUEUES.fetch(`http://q/clock?advance=${4 * 24 * 60 * 60 * 1000 + 1}`, { method: 'POST' });
      const deadline = Date.now() + 15000;
      let remaining;
      do {
        remaining = (await env.HELD.metrics()).backlogCount;
        if (remaining === 0) break;
        await new Promise(resolve => setTimeout(resolve, 10));
      } while (Date.now() < deadline);
      assert.equal(remaining, 0);
      console.log('Native full-shard refusal and four-day retention verified with upstream TEST_CLOCK');
    } finally {
      await ctx.exports.Seen.getByName('held').release();
    }
  },
};
