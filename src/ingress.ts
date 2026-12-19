// The callback route has no credentials, queues or general-purpose Bridge binding.
export default {
  fetch(req, env) {
    if (req.method !== 'POST' || new URL(req.url).pathname !== '/qq/events') return new Response(null, { status: 404 });
    return env.EVENTS.fetch(req);
  },
} satisfies ExportedHandler<{ EVENTS: Fetcher }>;
