import {fileURLToPath} from 'node:url';
import {unblockOrigin} from './origin-budget.mjs';

// Run with the service stopped, after confirming that access is authorized.
const directory=process.env.LINE_DATA_DIR || fileURLToPath(new URL('../data/lines/',import.meta.url));
try {
 console.log(await unblockOrigin(directory) ? 'Origin access block cleared' : 'Origin access was not blocked');
} catch(error) {
 console.error(error.code==='origin_authority_locked' ? 'Stop the service before clearing the block' : `Cannot clear the block: ${error.code || error.message}`);
 process.exitCode=1;
}
