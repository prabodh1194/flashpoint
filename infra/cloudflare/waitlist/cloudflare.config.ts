import { bindings, defineConfig, triggers } from "cf/config";

export default defineConfig({
  accountId: "9d85e05d12ed9af11c468ce7df0f53ff",
  worker: {
    name: "flashpoint-waitlist",
    entrypoint: "./worker.js",
    compatibilityDate: "2026-11-29",
    workersDev: false,
    observability: {
      enabled: true,
      logs: { enabled: true, invocationLogs: true },
      traces: { enabled: true },
    },
    triggers: [
      triggers.fetch({
        pattern: "waitlist.flashpointdb.com/*",
        zone: "flashpointdb.com",
      }),
    ],
    env: {
      WAITLIST: bindings.kv({ id: "0557c88418a64a58a0040a80f39d2c1c" }),
    },
  },
});
