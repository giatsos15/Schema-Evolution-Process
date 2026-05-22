import shutil
import os

tmp_dir = "/home/vsts/work/1/s/tmp_schema"
if os.path.exists(tmp_dir):
    shutil.rmtree(tmp_dir)
    print(f"The temporary folder {tmp_dir} was deleted.")
else:
    print(f"The folder {tmp_dir} does not exist.")
