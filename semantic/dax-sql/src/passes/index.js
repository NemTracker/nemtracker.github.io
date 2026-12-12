// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=77a4677';
import { ownRows } from './own-rows.js?v=77a4677';
import { fuse } from './fuse.js?v=77a4677';
import { joins } from './joins.js?v=77a4677';
import { standard } from './standard.js?v=77a4677';
import { outer } from './outer.js?v=77a4677';
import { exact } from './exact.js?v=77a4677';
import { share } from './share.js?v=77a4677';
import { inline } from './inline.js?v=77a4677';
import { renames } from './renames.js?v=77a4677';
import { prune } from './prune.js?v=77a4677';
import { pipe } from '../check.js?v=77a4677';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, exact, share, inline, renames, prune];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
