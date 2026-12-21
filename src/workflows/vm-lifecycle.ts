import { cascadeRevokeDelegationsForParent, poolComplete } from "../modules/pool/service.ts";
import {
  vmDownCore,
  vmReconcileCore,
  type VmDownOptions,
  type VmReconcileOptions,
} from "../modules/vm/service.ts";

export function vmDown(options: VmDownOptions) {
  return vmDownCore(options, {
    cascadeRevokeParent: ({ parentAgentId, stateDir }) =>
      cascadeRevokeDelegationsForParent({ parentAgentId, stateDir }),
  });
}

export function vmReconcile(options: VmReconcileOptions = {}) {
  return vmReconcileCore(options, {
    completeDelegation: (input) =>
      poolComplete({ ...input, __bypassDelegationProxy: true }),
  });
}
