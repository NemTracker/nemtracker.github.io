// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=f06f400';
import { ownRows } from './own-rows.js?v=f06f400';
import { fuse } from './fuse.js?v=f06f400';
import { joins } from './joins.js?v=f06f400';
import { standard } from './standard.js?v=f06f400';
import { outer } from './outer.js?v=f06f400';
import { exact } from './exact.js?v=f06f400';
import { share } from './share.js?v=f06f400';
import { inline } from './inline.js?v=f06f400';
import { renames } from './renames.js?v=f06f400';
import { prune } from './prune.js?v=f06f400';
import { pipe } from '../check.js?v=f06f400';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, exact, share, inline, renames, prune];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
