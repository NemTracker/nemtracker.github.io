// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=16c036d';
import { ownRows } from './own-rows.js?v=16c036d';
import { fuse } from './fuse.js?v=16c036d';
import { joins } from './joins.js?v=16c036d';
import { standard } from './standard.js?v=16c036d';
import { outer } from './outer.js?v=16c036d';
import { exact } from './exact.js?v=16c036d';
import { share } from './share.js?v=16c036d';
import { inline } from './inline.js?v=16c036d';
import { renames } from './renames.js?v=16c036d';
import { prune } from './prune.js?v=16c036d';
import { pipe } from '../check.js?v=16c036d';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, exact, share, inline, renames, prune];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
