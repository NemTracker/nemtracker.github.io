// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=f7fa85e';
import { ownRows } from './own-rows.js?v=f7fa85e';
import { fuse } from './fuse.js?v=f7fa85e';
import { joins } from './joins.js?v=f7fa85e';
import { standard } from './standard.js?v=f7fa85e';
import { outer } from './outer.js?v=f7fa85e';
import { exact } from './exact.js?v=f7fa85e';
import { share } from './share.js?v=f7fa85e';
import { inline } from './inline.js?v=f7fa85e';
import { renames } from './renames.js?v=f7fa85e';
import { prune } from './prune.js?v=f7fa85e';
import { pipe } from '../check.js?v=f7fa85e';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, exact, share, inline, renames, prune];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
