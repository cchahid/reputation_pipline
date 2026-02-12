#!/usr/bin/env python
"""
Environment Setup Script for Real-Time Brand Reputation Monitoring Pipeline

This script automates the environment setup process:
1. Create Python virtual environment
2. Install all dependencies
3. Copy and configure .env file
4. Validate setup
5. Provide next steps

Usage:
    python setup.py
"""

import os
import sys
import subprocess
import shutil
from pathlib import Path


class EnvironmentSetup:
    """Handle environment setup for the project."""

    def __init__(self):
        self.project_root = Path(__file__).parent
        self.venv_path = self.project_root / "venv"
        self.env_file = self.project_root / ".env"
        self.env_example = self.project_root / ".env.example"
        self.requirements = self.project_root / "requirements.txt"

    def print_header(self, text):
        """Print formatted section header."""
        print("\n" + "=" * 70)
        print(f"  {text}")
        print("=" * 70)

    def print_success(self, text):
        """Print success message."""
        print(f"✅ {text}")

    def print_info(self, text):
        """Print info message."""
        print(f"ℹ️  {text}")

    def print_warning(self, text):
        """Print warning message."""
        print(f"⚠️  {text}")

    def print_error(self, text):
        """Print error message."""
        print(f"❌ {text}")

    def check_python_version(self):
        """Verify Python version is 3.9 or higher."""
        self.print_header("STEP 1: Checking Python Version")

        version = sys.version_info
        version_str = f"{version.major}.{version.minor}.{version.micro}"

        if version.major < 3 or (version.major == 3 and version.minor < 9):
            self.print_error(f"Python {version_str} detected. Python 3.9+ required.")
            return False

        self.print_success(f"Python {version_str} detected ✓")
        print(f"Executable: {sys.executable}")
        return True

    def create_virtual_environment(self):
        """Create Python virtual environment."""
        self.print_header("STEP 2: Creating Virtual Environment")

        if self.venv_path.exists():
            self.print_warning(f"Virtual environment already exists: {self.venv_path}")
            response = input("Do you want to recreate it? (y/n): ").lower()
            if response == 'y':
                print("Removing existing venv...")
                shutil.rmtree(self.venv_path)
            else:
                self.print_info("Using existing virtual environment")
                return True

        try:
            print(f"Creating virtual environment at: {self.venv_path}")
            subprocess.check_call([sys.executable, "-m", "venv", str(self.venv_path)])
            self.print_success("Virtual environment created")
            return True
        except Exception as e:
            self.print_error(f"Failed to create virtual environment: {e}")
            return False

    def install_dependencies(self):
        """Install project dependencies."""
        self.print_header("STEP 3: Installing Dependencies")

        if not self.requirements.exists():
            self.print_error(f"requirements.txt not found at {self.requirements}")
            return False

        # Determine pip executable
        if os.name == 'nt':  # Windows
            pip_exe = self.venv_path / "Scripts" / "pip"
        else:  # Linux/Mac
            pip_exe = self.venv_path / "bin" / "pip"

        try:
            print(f"Installing dependencies from {self.requirements}")
            print("This may take a few minutes...")

            # Upgrade pip first
            print("\nUpgrading pip...")
            subprocess.check_call([str(pip_exe), "install", "--upgrade", "pip"])

            # Install requirements
            print("\nInstalling project dependencies...")
            subprocess.check_call([str(pip_exe), "install", "-r", str(self.requirements)])

            self.print_success("All dependencies installed")
            return True
        except Exception as e:
            self.print_error(f"Failed to install dependencies: {e}")
            return False

    def setup_env_file(self):
        """Setup .env configuration file."""
        self.print_header("STEP 4: Setting Up Environment Variables")

        if not self.env_example.exists():
            self.print_error(f".env.example not found at {self.env_example}")
            return False

        if self.env_file.exists():
            self.print_warning(".env file already exists")
            response = input("Do you want to overwrite it? (y/n): ").lower()
            if response != 'y':
                self.print_info("Keeping existing .env file")
                return self.validate_env_file()
            self.env_file.unlink()

        try:
            print(f"Copying {self.env_example} to {self.env_file}")
            shutil.copy(self.env_example, self.env_file)
            self.print_success(".env file created")

            self.print_info("\n🔑 IMPORTANT: You must add your Twitter Bearer Token!")
            print("\nEdit .env file and set:")
            print("  TWITTER_BEARER_TOKEN=your_actual_token_here")
            print("\nGet your token from: https://developer.twitter.com/en/portal/dashboard")

            return True
        except Exception as e:
            self.print_error(f"Failed to setup .env file: {e}")
            return False

    def validate_env_file(self):
        """Validate .env file has required variables."""
        if not self.env_file.exists():
            return True  # Not required yet

        with open(self.env_file, 'r') as f:
            content = f.read()

        if "TWITTER_BEARER_TOKEN=your_" in content:
            self.print_warning("TWITTER_BEARER_TOKEN not configured")
            return True  # File exists, just needs configuration

        return True

    def validate_setup(self):
        """Validate environment setup."""
        self.print_header("STEP 5: Validating Setup")

        checks = []

        # Check venv
        venv_exists = self.venv_path.exists()
        checks.append(("Virtual environment", venv_exists))

        # Check requirements
        req_exists = self.requirements.exists()
        checks.append(("requirements.txt", req_exists))

        # Check .env
        env_exists = self.env_file.exists()
        checks.append((".env file", env_exists))

        # Check config
        config_exists = (self.project_root / "config" / "config.yaml").exists()
        checks.append(("config.yaml", config_exists))

        # Check docker-compose
        docker_exists = (self.project_root / "docker" / "docker-compose.yml").exists()
        checks.append(("docker-compose.yml", docker_exists))

        all_valid = True
        for check_name, exists in checks:
            status = "✓" if exists else "✗"
            print(f"  {status} {check_name}")
            if not exists:
                all_valid = False

        if all_valid:
            self.print_success("Environment validation passed")
        else:
            self.print_warning("Some components missing")

        return all_valid

    def print_next_steps(self):
        """Print next steps for the user."""
        self.print_header("NEXT STEPS")

        print("""
1️⃣  CONFIGURE YOUR ENVIRONMENT
   Edit .env file and add your Twitter Bearer Token:
   
   nano .env  (or use your favorite editor)
   
   Set: TWITTER_BEARER_TOKEN=your_actual_token_here

2️⃣  ACTIVATE VIRTUAL ENVIRONMENT
   
   On Windows:
     venv\\Scripts\\activate
   
   On macOS/Linux:
     source venv/bin/activate

3️⃣  START DOCKER INFRASTRUCTURE
   
   cd docker
   docker-compose up -d
   
   Wait for all services to be UP:
   docker-compose ps

4️⃣  RUN THE PIPELINE
   
   Terminal 1 (Extract):
     python main.py --extract
   
   Terminal 2 (Transform):
     python main.py --transform
   
   Terminal 3 (Monitor):
     docker exec reputation-kafka kafka-console-consumer.sh \\
       --bootstrap-server localhost:9092 \\
       --topic processed_tweets

5️⃣  MONITOR & VISUALIZE
   
   - Kafka UI: http://localhost:8080
   - Kibana: http://localhost:5601
   - Elasticsearch: http://localhost:9200

📚 DOCUMENTATION
   - Quick start: QUICKSTART.md
   - Complete guide: README.md
   - Developer guide: CONTRIBUTING.md
""")

    def run(self):
        """Execute complete setup."""
        print("""
╔═══════════════════════════════════════════════════════════════════╗
║   Real-Time Brand Reputation Monitoring Pipeline - Setup         ║
╚═══════════════════════════════════════════════════════════════════╝
""")

        # Run setup steps
        steps = [
            ("Checking Python Version", self.check_python_version),
            ("Creating Virtual Environment", self.create_virtual_environment),
            ("Installing Dependencies", self.install_dependencies),
            ("Setting Up Environment File", self.setup_env_file),
            ("Validating Setup", self.validate_setup),
        ]

        for step_name, step_func in steps:
            try:
                if not step_func():
                    self.print_error(f"{step_name} failed")
                    return False
            except Exception as e:
                self.print_error(f"{step_name} error: {e}")
                return False

        self.print_header("✅ SETUP COMPLETE!")
        self.print_next_steps()

        return True


def main():
    """Main entry point."""
    setup = EnvironmentSetup()
    success = setup.run()
    sys.exit(0 if success else 1)


if __name__ == "__main__":
    main()

