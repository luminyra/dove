# Run the repository checks for the transport or database module in this directory.
module := $(notdir $(CURDIR))

.PHONY: check integration
check:
	$(MAKE) -C .. check MODULES=$(module)

integration:
	$(MAKE) -C .. integration-$(module)
