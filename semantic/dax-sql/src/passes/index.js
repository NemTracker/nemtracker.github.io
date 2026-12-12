// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=3de4f0a';
import { ownRows } from './own-rows.js?v=3de4f0a';
import { fuse } from './fuse.js?v=3de4f0a';
import { joins } from './joins.js?v=3de4f0a';
import { standard } from './standard.js?v=3de4f0a';
import { outer } from './outer.js?v=3de4f0a';
import { exact } from './exact.js?v=3de4f0a';
import { share } from './share.js?v=3de4f0a';
import { inline } from './inline.js?v=3de4f0a';
import { renames } from './renames.js?v=3de4f0a';
import { prune } from './prune.js?v=3de4f0a';
import { pipe } from '../check.js?v=3de4f0a';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, exact, share, inline, renames, prune];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
