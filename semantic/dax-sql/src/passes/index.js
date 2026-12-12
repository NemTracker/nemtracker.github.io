// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=01a7707';
import { ownRows } from './own-rows.js?v=01a7707';
import { fuse } from './fuse.js?v=01a7707';
import { joins } from './joins.js?v=01a7707';
import { standard } from './standard.js?v=01a7707';
import { outer } from './outer.js?v=01a7707';
import { exact } from './exact.js?v=01a7707';
import { share } from './share.js?v=01a7707';
import { inline } from './inline.js?v=01a7707';
import { renames } from './renames.js?v=01a7707';
import { prune } from './prune.js?v=01a7707';
import { pipe } from '../check.js?v=01a7707';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, exact, share, inline, renames, prune];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
