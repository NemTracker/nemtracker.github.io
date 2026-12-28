// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=66bf66a';
import { ownRows } from './own-rows.js?v=66bf66a';
import { fuse } from './fuse.js?v=66bf66a';
import { joins } from './joins.js?v=66bf66a';
import { standard } from './standard.js?v=66bf66a';
import { outer } from './outer.js?v=66bf66a';
import { exact } from './exact.js?v=66bf66a';
import { share } from './share.js?v=66bf66a';
import { inline } from './inline.js?v=66bf66a';
import { renames } from './renames.js?v=66bf66a';
import { prune } from './prune.js?v=66bf66a';
import { pipe } from '../check.js?v=66bf66a';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, share, inline, renames, prune, exact];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
