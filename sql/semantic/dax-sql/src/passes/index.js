// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=d21eb6e';
import { ownRows } from './own-rows.js?v=d21eb6e';
import { fuse } from './fuse.js?v=d21eb6e';
import { joins } from './joins.js?v=d21eb6e';
import { standard } from './standard.js?v=d21eb6e';
import { outer } from './outer.js?v=d21eb6e';
import { exact } from './exact.js?v=d21eb6e';
import { share } from './share.js?v=d21eb6e';
import { inline } from './inline.js?v=d21eb6e';
import { renames } from './renames.js?v=d21eb6e';
import { prune } from './prune.js?v=d21eb6e';
import { pipe } from '../check.js?v=d21eb6e';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, share, inline, renames, prune, exact];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
