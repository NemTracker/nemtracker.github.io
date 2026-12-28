// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=865c03c';
import { ownRows } from './own-rows.js?v=865c03c';
import { fuse } from './fuse.js?v=865c03c';
import { joins } from './joins.js?v=865c03c';
import { standard } from './standard.js?v=865c03c';
import { outer } from './outer.js?v=865c03c';
import { exact } from './exact.js?v=865c03c';
import { share } from './share.js?v=865c03c';
import { inline } from './inline.js?v=865c03c';
import { renames } from './renames.js?v=865c03c';
import { prune } from './prune.js?v=865c03c';
import { pipe } from '../check.js?v=865c03c';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, exact, share, inline, renames, prune];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
