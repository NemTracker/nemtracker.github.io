// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=a8ee645';
import { ownRows } from './own-rows.js?v=a8ee645';
import { fuse } from './fuse.js?v=a8ee645';
import { joins } from './joins.js?v=a8ee645';
import { standard } from './standard.js?v=a8ee645';
import { outer } from './outer.js?v=a8ee645';
import { exact } from './exact.js?v=a8ee645';
import { share } from './share.js?v=a8ee645';
import { inline } from './inline.js?v=a8ee645';
import { renames } from './renames.js?v=a8ee645';
import { prune } from './prune.js?v=a8ee645';
import { pipe } from '../check.js?v=a8ee645';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, share, inline, renames, prune, exact];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
