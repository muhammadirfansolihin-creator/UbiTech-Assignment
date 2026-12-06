
ifndef QCONFIG
QCONFIG=qconfig.mk
endif
include $(QCONFIG)

NAME=UbiTech-SIL



#This has to be included last
include $(MKFILES_ROOT)/qtargets.mk
