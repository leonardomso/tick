# Changelog

## [0.4.0](https://github.com/leonardomso/tick/compare/v0.3.0...v0.4.0) (2026-12-14)


### Features

* **group:** add Scope.Drain, which returns at its deadline ([b64e132](https://github.com/leonardomso/tick/commit/b64e132ea262a7a04b34851dcf544dd18231eb4c))

## [0.3.0](https://github.com/leonardomso/tick/compare/v0.2.0...v0.3.0) (2026-12-13)


### ⚠ BREAKING CHANGES

* **pool:** A task whose context ends in the queue ends at once, and not when a worker is free. The error of a pool task that has a failure beside the cancel is now reported as lost if nobody reads it.
* **group:** After a cancel, the error of Run, RunAll, Collect and CollectAll also has a failure that a task returned together with the error of its context, and the words that a task added to it.
* **loop:** Loop and Every fail the group with an error that is joined with ErrStop or with the error of the context. Return only ErrStop, or only ctx.Err(), to end without an error.

### Features

* add Open and Scope, a group that lives in a struct ([4ff29ad](https://github.com/leonardomso/tick/commit/4ff29ad6a6f188d9ddfe7ac30c9d642ee6fd9941))
* add RunJoin, which cancels at the first failure and returns every error ([4ff29ad](https://github.com/leonardomso/tick/commit/4ff29ad6a6f188d9ddfe7ac30c9d642ee6fd9941))
* **batch:** add WaitForAnswer and Values to the policy ([549e182](https://github.com/leonardomso/tick/commit/549e18202d151a0c0e1aa81219d2ba8aefe8dd2b))
* **guard:** add RetryPolicy.Delay, for a service that says when to come back ([0b61f4f](https://github.com/leonardomso/tick/commit/0b61f4ff14264ac8a94cbba421612250c9ae9a73))
* **guard:** show the state of a breaker, and use it without a function ([0b61f4f](https://github.com/leonardomso/tick/commit/0b61f4ff14264ac8a94cbba421612250c9ae9a73))
* **pool:** add Drain, which waits without a cancel ([18eeef9](https://github.com/leonardomso/tick/commit/18eeef9cb66980d2c55f09906fc2ca54ba2441ce))
* **pool:** count the accepted, dropped and refused tasks, and allow tick.NoLimit workers ([18eeef9](https://github.com/leonardomso/tick/commit/18eeef9cb66980d2c55f09906fc2ca54ba2441ce))
* **share:** add NewWith, whose policy can give a call the values of its first caller ([549e182](https://github.com/leonardomso/tick/commit/549e18202d151a0c0e1aa81219d2ba8aefe8dd2b))


### Bug Fixes

* **core:** never report an error as lost while a caller reads it ([7c46741](https://github.com/leonardomso/tick/commit/7c46741370aa8cc0e1755fbe26e5a7f649fd2b2f))
* **group:** keep what a canceled task says ([4ff29ad](https://github.com/leonardomso/tick/commit/4ff29ad6a6f188d9ddfe7ac30c9d642ee6fd9941))
* **loop:** keep a failure that is joined with ErrStop or with a cancel ([01a50db](https://github.com/leonardomso/tick/commit/01a50dbd1842dc9f6858596541baad0516802e0c))
* **pool:** free the place of a canceled task at once ([18eeef9](https://github.com/leonardomso/tick/commit/18eeef9cb66980d2c55f09906fc2ca54ba2441ce))
* **share:** keep a failure beside the cancel for the last caller that leaves ([549e182](https://github.com/leonardomso/tick/commit/549e18202d151a0c0e1aa81219d2ba8aefe8dd2b))

## [0.2.0](https://github.com/leonardomso/tick/compare/v0.1.0...v0.2.0) (2026-12-13)


### ⚠ BREAKING CHANGES

* name each setting, and refuse a time without a unit
* give the body of Run and RunAll the context of the group

### Features

* give the body of Run and RunAll the context of the group ([8f54039](https://github.com/leonardomso/tick/commit/8f5403979052d03108abe0cdb36af37c1103b939))
* name each setting, and refuse a time without a unit ([9fddaa5](https://github.com/leonardomso/tick/commit/9fddaa5ab7e78756be850007798d56ec883330d9))
* **pool:** report an error that nobody read ([a7f0374](https://github.com/leonardomso/tick/commit/a7f0374fcc90cf6f65579187ff189e05350bbe84))


### Bug Fixes

* **pool:** hold no goroutine while there is no work ([a3f9508](https://github.com/leonardomso/tick/commit/a3f95082582d41131fe35e14fb8721ec6e95f78c))


### Performance Improvements

* make Map as fast with a hook that sees no tasks as without one ([6f74b4c](https://github.com/leonardomso/tick/commit/6f74b4cb1629bd67916478c4ef5ac6bd8d9a14ca))

## 0.1.0 (2026-12-13)


### Features

* publish the first version ([c921bd9](https://github.com/leonardomso/tick/commit/c921bd942be44fe88b2ea7629fa5b8bc7db5ce5a))
