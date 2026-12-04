# AKS as an example cluster for AEI. Included by the root Makefile; all the logic is
# in hack/aks/cluster.sh. AEI needs only a kubeconfig (see `deploy`), so nothing
# outside this directory knows about Azure.
#
# Settings are AKS_* variables, given on the make command line or in the environment.
# The script holds their defaults and documents each one. The common ones:
#     AKS_RESOURCE_GROUP=aei  AKS_CLUSTER=aei  AKS_LOCATION=westus2  AKS_SUBSCRIPTION=
#     AKS_SYSTEM_NODE_COUNT=1 AKS_SYSTEM_VM_SIZE=Standard_D2s_v7
#     AKS_KATA_NODE_COUNT=1   AKS_KATA_VM_SIZE=Standard_D4s_v7
#     AKS_KATA_MIN_COUNT=1    AKS_KATA_MAX_COUNT=3   the Kata pool's autoscaling range
#     AKS_KATA_AUTOSCALE=true           (false: a fixed pool of AKS_KATA_NODE_COUNT)
#     AKS_KATA_TAINT=aei.dev/agent-runs=true:NoSchedule   reserves the Kata pool for
#                                       agent runs (empty: no taint)
#     AKS_KUBERNETES_VERSION=           (empty: the AKS default; a starting point)
#     AKS_AUTO_UPGRADE_CHANNEL=stable   AKS_NODE_OS_UPGRADE_CHANNEL=NodeImage
#                                       automatic Kubernetes / node OS image upgrades
#     AKS_ENTRA_ID=true                 Microsoft Entra ID + Azure RBAC on a NEW cluster
#                                       (some Azure Policies require it); false: off
#     AKS_ENTRA_ADMIN_GROUPS=<ids>      Entra groups made cluster admins (default: none)
#     AKS_DISABLE_LOCAL_ACCOUNTS=true   no static admin certificate on a NEW cluster: the
#                                       kubeconfig signs in through kubelogin, and your az
#                                       account gets RBAC Cluster Admin (AKS_GRANT_CREATOR_ADMIN)
#     AKS_CILIUM=true                   Azure CNI overlay + Cilium, which enforces NetworkPolicy
#     AKS_ENCRYPTION_AT_HOST=true       both pools (subscription feature EncryptionAtHost)
#     AKS_SYSTEM_TRUSTED_LAUNCH=true    Secure Boot + vTPM on the system pool (never Kata)
#     AKS_TIER=standard                 or free; empty leaves it (Premium is not offered)
#     AKS_IMAGE_CLEANER_HOURS=168
#     AKS_MAINTENANCE_DAY=Sunday        weekly windows for both upgrade channels (empty: none)
#     AKS_KMS=false                     true: Key Vault KMS for Secrets in etcd; then every Secret
#                                       is rewritten once (needs update on all Secrets)
#     AKS_KMS_REWRITE_SECRETS=false     true: rewrite them on a cluster whose KMS create-aks did not turn on
#     AKS_API_AUTHORIZED_IP_RANGES=     CIDRs allowed to reach the API server (default: any)
#     AKS_KUBECONFIG=~/.kube/aei-aks-<cluster>.kubeconfig
#     AKS_CREATE_ACR=true | AKS_ATTACH_ACR=<existing registry> | AKS_ACR_NAME=<name>
#     AKS_PUBLIC_IP=<name> [AKS_PUBLIC_IP_DNS_LABEL=<label>]   a static public IP for an
#                                       app's LoadBalancer Service (default: none)
#     AKS_DRY_RUN=1                     print the az commands, run nothing
# Use AKS_DRY_RUN=1, not `make -n`, to preview.

# Variables set on the make command line reach the script through the environment
# (make exports them); nothing is redeclared here, so the defaults live in one place.
.PHONY: create-aks
create-aks: ## create/reuse an AKS cluster that satisfies AEI (Kata pool + registry); writes a kubeconfig file. AKS_DRY_RUN=1 previews
	@hack/aks/cluster.sh create

.PHONY: delete-aks
delete-aks: ## delete what create-aks made; prints the plan and stops unless AKS_CONFIRM_DELETE=<resource group>
	@hack/aks/cluster.sh delete

.PHONY: test-aks
test-aks: ## offline tests of hack/aks/cluster.sh's delete, role and KMS decisions (stubbed az; nothing reaches Azure)
	@bash hack/aks/cluster_test.sh
