// Run the whole platform as local processes (needs Redis, Redpanda/Kafka
// and Postgres already up - see README quickstart).
//
//   npm run stack
import { startStack } from './lib/stack.js';

console.log('starting all 7 services...');
const stack = await startStack({}, { quiet: false });
console.log('\nstampede is up: http://localhost:4700\n');

for (const sig of ['SIGINT', 'SIGTERM']) {
  process.on(sig, () => {
    stack.stop();
    process.exit(0);
  });
}
