# Replica exchange and asynchronous molecular sampling

The ensemble driver launches independent trajectories and collects adaptive epochs. Its coordinate-reseeding policy is exploratory. Selection favors rarely visited bins, so raw frame counts inherit the selection policy. Grouping descendants by their original root helps describe variability, while a physical estimator would require an explicit sampling model.

## Temperature and Hamiltonian replica exchange

An exchange protocol has to preserve the joint target distribution. At a mutually completed integration step, form a pairing independent of the candidate energies. For fixed-volume temperature exchange using a shared potential, the log acceptance ratio is `(beta_i - beta_j) * (U_i - U_j)`. Compare a recorded uniform draw against that ratio capped at zero. An implementation must also define the velocity transformation when a configuration switches temperature, manage thermostat state, and track whether state or temperature labels are swapped. For Hamiltonian exchange, evaluate the reduced potentials for both configurations in both states at that step. [Original replica-exchange MD formulation](https://www.sciencedirect.com/science/article/pii/S0009261499011239)

A future coordinator would need to durably record the pair, pre-exchange checkpoint hashes, energies, draw and accepted assignment in one transaction. Keep the next segment fenced until that decision is durable. A worker's retry or delayed result should replay the same pair decision. Validate against trusted GROMACS replica exchange on one host with identical states, then check energy histograms by state, acceptance rates, round trips and effective samples. A single synchronized integrator or per-step LAN exchange is outside this design.

## Asynchronous execution and weighted paths

Dispatching independent trajectories asynchronously is compatible with this runtime. Choosing the first available continuation as a scientific resampling rule can overrepresent states that finish quickly or sit on faster workers. Use logical sampling times for statistical decisions. Keep scheduling independent of resampling randomness, and record the snapshot of observations used for a decision.

For an unbiased weighted-ensemble extension, begin with an appropriate initial ensemble and explicit weights. At predeclared logical boundaries, split paths by conserving their combined weight and merge paths through weight-proportional selection. Persist lineage, simulation time, weights, resampling decisions, and any source or sink conditions. Use arrival-order-independent bookkeeping so a failed lease restores both the physical and statistical state. Validate weight conservation and expected observables against brute-force trajectories or a model with known behavior before testing more ambitious asynchronous schemes. [Exact weighted-ensemble resampling](https://pmc.ncbi.nlm.nih.gov/articles/PMC2830257/), [WESTPA 2.0](https://pubs.acs.org/doi/10.1021/acs.jctc.1c01154)

These protocols are investigation results. The shipped adaptive policy has neither replica exchange nor weighted path estimators.
