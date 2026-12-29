import { defineConfig } from "vitest/config";

/**
 * The service against the real keeper, whose image another repository builds. Run it with
 * `POSTIMAP_TEST_KEEPER_IMAGE=<image> npm run test:keeper`; without an image it fails.
 */
export default defineConfig({
  test: {
    include: ["tests/keeper/**/*.test.ts"],
    environment: "node",
    testTimeout: 180_000,
    hookTimeout: 60_000,
    globalSetup: ["tests/setup/global-setup.ts"],
    pool: "forks",
    fileParallelism: false,
  },
});
