// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=75c3011';
import { ownRows } from './own-rows.js?v=75c3011';
import { fuse } from './fuse.js?v=75c3011';
import { joins } from './joins.js?v=75c3011';
import { standard } from './standard.js?v=75c3011';
import { outer } from './outer.js?v=75c3011';
import { exact } from './exact.js?v=75c3011';
import { share } from './share.js?v=75c3011';
import { inline } from './inline.js?v=75c3011';
import { renames } from './renames.js?v=75c3011';
import { prune } from './prune.js?v=75c3011';
import { pipe } from '../check.js?v=75c3011';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, exact, share, inline, renames, prune];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
