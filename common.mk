
ifndef QCONFIG
QCONFIG=qconfig.mk
endif
include $(QCONFIG)

NAME=Ubiquitous_Computing_Assignment



#This has to be included last
include $(MKFILES_ROOT)/qtargets.mk
