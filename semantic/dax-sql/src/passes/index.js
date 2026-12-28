// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=14938ef';
import { ownRows } from './own-rows.js?v=14938ef';
import { fuse } from './fuse.js?v=14938ef';
import { joins } from './joins.js?v=14938ef';
import { standard } from './standard.js?v=14938ef';
import { outer } from './outer.js?v=14938ef';
import { exact } from './exact.js?v=14938ef';
import { share } from './share.js?v=14938ef';
import { inline } from './inline.js?v=14938ef';
import { renames } from './renames.js?v=14938ef';
import { prune } from './prune.js?v=14938ef';
import { pipe } from '../check.js?v=14938ef';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, exact, share, inline, renames, prune];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
