// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=d70b23d';
import { ownRows } from './own-rows.js?v=d70b23d';
import { fuse } from './fuse.js?v=d70b23d';
import { joins } from './joins.js?v=d70b23d';
import { standard } from './standard.js?v=d70b23d';
import { outer } from './outer.js?v=d70b23d';
import { exact } from './exact.js?v=d70b23d';
import { share } from './share.js?v=d70b23d';
import { inline } from './inline.js?v=d70b23d';
import { renames } from './renames.js?v=d70b23d';
import { prune } from './prune.js?v=d70b23d';
import { pipe } from '../check.js?v=d70b23d';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, exact, share, inline, renames, prune];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
