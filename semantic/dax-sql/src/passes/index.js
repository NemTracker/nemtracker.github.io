// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=bfcc30f';
import { ownRows } from './own-rows.js?v=bfcc30f';
import { fuse } from './fuse.js?v=bfcc30f';
import { joins } from './joins.js?v=bfcc30f';
import { standard } from './standard.js?v=bfcc30f';
import { outer } from './outer.js?v=bfcc30f';
import { exact } from './exact.js?v=bfcc30f';
import { share } from './share.js?v=bfcc30f';
import { inline } from './inline.js?v=bfcc30f';
import { renames } from './renames.js?v=bfcc30f';
import { prune } from './prune.js?v=bfcc30f';
import { pipe } from '../check.js?v=bfcc30f';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, exact, share, inline, renames, prune];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
