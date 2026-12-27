First attempt (2026-12-25 16:38 IST): the driver refused to start because a plain Configuration had not yet loaded
mapred-site.xml, so mapreduce.framework.name read as "local". No job was submitted and nothing was written.
Fix: PipelineDriver.main now passes a JobConf to ToolRunner. Kept as evidence that the YARN-only guard works.
