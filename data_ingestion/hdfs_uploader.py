"""
HDFS Uploader - Upload data to Hadoop HDFS
"""

import os
from hdfs import InsecureClient
from pathlib import Path
from loguru import logger
from dotenv import load_dotenv

load_dotenv()

logger.add("logs/hdfs_upload.log", rotation="500 MB", level="INFO")


class HDFSUploader:
    """Upload files to HDFS"""
    
    def __init__(self):
        """Initialize HDFS client"""
        hdfs_namenode = os.getenv('HDFS_NAMENODE', 'localhost')
        hdfs_port = os.getenv('HDFS_PORT', '9870')
        hdfs_user = os.getenv('HDFS_USER', 'hadoop')
        
        self.hdfs_url = f"http://{hdfs_namenode}:{hdfs_port}"
        self.base_path = os.getenv('HDFS_BASE_PATH', '/user/stocks')
        
        logger.info(f"Connecting to HDFS at {self.hdfs_url}")
        
        try:
            self.client = InsecureClient(self.hdfs_url, user=hdfs_user)
            logger.info("HDFS client initialized successfully")
        except Exception as e:
            logger.error(f"Failed to initialize HDFS client: {str(e)}")
            raise
    
    def create_directory(self, path):
        """Create directory in HDFS"""
        try:
            full_path = f"{self.base_path}/{path}"
            self.client.makedirs(full_path)
            logger.info(f"Created directory: {full_path}")
            return True
        except Exception as e:
            logger.error(f"Error creating directory {path}: {str(e)}")
            return False
    
    def upload_file(self, local_path, hdfs_path=None):
        """
        Upload file to HDFS
        
        Args:
            local_path (str): Local file path
            hdfs_path (str): HDFS destination path
        """
        try:
            if hdfs_path is None:
                hdfs_path = Path(local_path).name
            
            full_hdfs_path = f"{self.base_path}/{hdfs_path}"
            
            logger.info(f"Uploading {local_path} to {full_hdfs_path}")
            
            with open(local_path, 'rb') as f:
                self.client.write(full_hdfs_path, f, overwrite=True)
            
            logger.info(f"Successfully uploaded to HDFS")
            return full_hdfs_path
            
        except Exception as e:
            logger.error(f"Error uploading file: {str(e)}")
            return None
    
    def list_files(self, path=""):
        """List files in HDFS directory"""
        try:
            full_path = f"{self.base_path}/{path}"
            files = self.client.list(full_path)
            logger.info(f"Files in {full_path}: {files}")
            return files
        except Exception as e:
            logger.error(f"Error listing files: {str(e)}")
            return []
    
    def download_file(self, hdfs_path, local_path):
        """Download file from HDFS"""
        try:
            full_hdfs_path = f"{self.base_path}/{hdfs_path}"
            
            logger.info(f"Downloading {full_hdfs_path} to {local_path}")
            
            with open(local_path, 'wb') as f:
                self.client.download(full_hdfs_path, f)
            
            logger.info("Download successful")
            return True
            
        except Exception as e:
            logger.error(f"Error downloading file: {str(e)}")
            return False


def main():
    """Test HDFS upload"""
    import argparse
    
    parser = argparse.ArgumentParser(description='Upload files to HDFS')
    parser.add_argument('--file', type=str, required=True,
                       help='Local file path to upload')
    parser.add_argument('--dest', type=str, default=None,
                       help='HDFS destination path')
    
    args = parser.parse_args()
    
    uploader = HDFSUploader()
    uploader.upload_file(args.file, args.dest)


if __name__ == "__main__":
    main()
