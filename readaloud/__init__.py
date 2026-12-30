"""read-aloud's new core, built beside the old ``app/`` package during the restructure.

Layers (imports only point down):
    base       config, domain models, ids, clock          (imports nothing from the project)
    contracts  versioned worker <-> server messages        (imports base)
    core       rules, written against ports                (imports base, contracts)
    adapters   real technology plugged into the ports      (imports core, base, contracts)
    apps       entry points that wire adapters into core   (imports anything below)
"""
