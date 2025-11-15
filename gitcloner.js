#!/usr/bin/env node

/**
 * gitcloner - Accelerated Git Repository Downloader
 * Downloads git repositories as ZIP archives using multi-threaded downloaders
 * and initializes them as git repositories.
 */

const { execSync, spawn } = require('child_process');
const fs = require('fs');
const path = require('path');
const https = require('https');
const http = require('http');
const { promisify } = require('util');
const stream = require('stream');
const pipeline = promisify(stream.pipeline);

// Try to load adm-zip if available
let AdmZip;
try {
  AdmZip = require('adm-zip');
} catch (err) {
  // adm-zip not available, will use system tools
  AdmZip = null;
}

// Get version from package.json
function getVersion() {
  try {
    const pkgPath = path.join(__dirname, 'package.json');
    const pkg = JSON.parse(fs.readFileSync(pkgPath, 'utf8'));
    return pkg.version;
  } catch (err) {
    // Fallback if package.json not found
    return '1.0.0';
  }
}

// ANSI color codes for console output
const colors = {
  reset: '\x1b[0m',
  bright: '\x1b[1m',
  green: '\x1b[32m',
  yellow: '\x1b[33m',
  red: '\x1b[31m',
  blue: '\x1b[34m',
  cyan: '\x1b[36m',
};

function log(message, color = 'reset') {
  console.log(`${colors[color]}${message}${colors.reset}`);
}

function error(message) {
  log(`ERROR: ${message}`, 'red');
  process.exit(1);
}

function success(message) {
  log(`✓ ${message}`, 'green');
}

function info(message) {
  log(`→ ${message}`, 'cyan');
}

function warn(message) {
  log(`⚠ ${message}`, 'yellow');
}

// Show help message
function showHelp() {
  console.log(`
${colors.bright}gitcloner - Accelerated Git Repository Downloader${colors.reset}

${colors.bright}Usage:${colors.reset}
  gitcloner <repository-url> [options]

${colors.bright}Options:${colors.reset}
  -b, --branch <branch>        Specify branch to clone (default: main)
  -x, --connections <num>      Number of parallel connections (default: 16)
  -s, --split <num>            Number of download segments (default: 16)
  -m, --method <method>        Download method: 'zip' (fast, no history) or 'clone' (full git clone)
  --clone                      Use full git clone instead of ZIP download (same as -m clone)
  -v, --version                Show version number
  -h, --help                   Show this help message

${colors.bright}Examples:${colors.reset}
  ${colors.cyan}# Clone main branch with default settings${colors.reset}
  gitcloner https://github.com/user/repo.git

  ${colors.cyan}# Clone specific branch${colors.reset}
  gitcloner https://github.com/user/repo.git -b develop

  ${colors.cyan}# Clone with custom parallel connections and segments (faster)${colors.reset}
  gitcloner https://github.com/user/repo.git -b main -x 32 -s 32

  ${colors.cyan}# Maximum speed (use with fast internet)${colors.reset}
  gitcloner https://github.com/user/repo.git -b main -x 64 -s 64

  ${colors.cyan}# Clone GitLab repository${colors.reset}
  gitcloner https://gitlab.com/user/repo.git -b main -x 10 -s 10

  ${colors.cyan}# Use full git clone (with history) instead of ZIP${colors.reset}
  gitcloner https://github.com/user/repo.git --clone -b main

${colors.bright}Supported Hosts:${colors.reset}
  • GitHub (github.com)
  • GitLab (gitlab.com)

${colors.bright}Requirements:${colors.reset}
  • Node.js (v12+)
  • Git
  • aria2c (recommended for fastest downloads) or curl (fallback)
  • 7zip (recommended for fastest extraction) or unzip (fallback)

${colors.bright}Performance Tips:${colors.reset}
  • Install aria2c for fastest downloads: brew install aria2 (macOS) or apt install aria2 (Linux)
  • Install 7zip for fastest extraction: brew install p7zip (macOS) or apt install p7zip-full (Linux)
  • Increase connections: -x 32 -s 32 (for very fast connections)
`);
  process.exit(0);
}

// Show version
function showVersion() {
  const version = getVersion();
  console.log(`gitcloner v${version}`);
  process.exit(0);
}

// Parse command line arguments
function parseArgs() {
  const args = process.argv.slice(2);
  
  // Handle help flag
  if (args.length === 0 || args[0] === '-h' || args[0] === '--help') {
    showHelp();
  }
  
  // Handle version flag
  if (args[0] === '-v' || args[0] === '--version') {
    showVersion();
  }

  const config = {
    url: null,
    branch: 'main',
    connections: 16, // Increased default for faster downloads
    split: 16, // Increased default for better parallelization
    method: 'zip', // 'zip' for fast download, 'clone' for full git clone with history
  };

  for (let i = 0; i < args.length; i++) {
    const arg = args[i];
    
    if (arg.startsWith('-')) {
      if (arg === '-b' || arg === '--branch') {
        config.branch = args[++i];
      } else if (arg === '-x' || arg === '--connections') {
        config.connections = parseInt(args[++i], 10);
      } else if (arg === '-s' || arg === '--split') {
        config.split = parseInt(args[++i], 10);
      } else if (arg === '-m' || arg === '--method') {
        const method = args[++i];
        if (method === 'zip' || method === 'clone') {
          config.method = method;
        } else {
          error(`Invalid method: ${method}. Use 'zip' or 'clone'`);
        }
      } else if (arg === '--clone') {
        config.method = 'clone';
      }
    } else if (!config.url) {
      config.url = arg;
    }
  }

  if (!config.url) {
    error('Repository URL is required');
  }

  // Validate URL
  try {
    new URL(config.url);
  } catch (e) {
    error('Invalid repository URL');
  }

  // Validate numeric options
  if (isNaN(config.connections) || config.connections < 1) {
    error('Connections must be a positive number');
  }
  if (isNaN(config.split) || config.split < 1) {
    error('Split must be a positive number');
  }

  return config;
}

// Check if a command exists (cross-platform)
function commandExists(command) {
  try {
    if (process.platform === 'win32') {
      execSync(`where ${command}`, { stdio: 'ignore' });
    } else {
      execSync(`which ${command}`, { stdio: 'ignore' });
    }
    return true;
  } catch {
    return false;
  }
}

// Parse GitHub URL to get ZIP download URL
function getZipUrl(repoUrl, branch) {
  // Handle GitHub URLs
  const githubMatch = repoUrl.match(/github\.com[/:]([^/]+)\/([^/]+?)(?:\.git)?$/);
  if (githubMatch) {
    const [, owner, repo] = githubMatch;
    // Use the refs/heads/ format (correct format for GitHub)
    return `https://github.com/${owner}/${repo}/archive/refs/heads/${branch}.zip`;
  }

  // Handle GitLab URLs
  const gitlabMatch = repoUrl.match(/gitlab\.com[/:](.+?)(?:\.git)?$/);
  if (gitlabMatch) {
    const [, path] = gitlabMatch;
    return `https://gitlab.com/${path}/-/archive/${branch}/${path.replace(/\//g, '-')}-${branch}.zip`;
  }

  // For other git hosts, try common patterns
  // This is a fallback - may not work for all hosts
  error(`Unsupported repository host. Currently supports GitHub and GitLab.`);
}

// Try alternative ZIP URL formats if the first one fails
function getAlternativeZipUrls(repoUrl, branch) {
  const githubMatch = repoUrl.match(/github\.com[/:]([^/]+)\/([^/]+?)(?:\.git)?$/);
  if (githubMatch) {
    const [, owner, repo] = githubMatch;
    return [
      `https://github.com/${owner}/${repo}/archive/${branch}.zip`, // Simpler format as fallback
    ];
  }
  return [];
}

// Get git credentials for authentication (uses git credential helper)
async function getGitCredentials(repoUrl) {
  return new Promise((resolve, reject) => {
    try {
      // Use git credential fill to get credentials
      // This uses git's credential helper (SSH keys, credential manager, etc.)
      const gitEnv = {
        ...process.env,
        GIT_TERMINAL_PROMPT: '1',
      };
      
      // Test authentication by doing ls-remote (this will trigger credential helper)
      // We'll extract credentials from git's credential helper if available
      const testAuth = spawn('git', ['ls-remote', '--heads', repoUrl], {
        stdio: ['inherit', 'pipe', 'pipe'],
        env: gitEnv,
        shell: true
      });
      
      let output = '';
      let errorOutput = '';
      
      testAuth.stdout.on('data', (data) => {
        output += data.toString();
      });
      
      testAuth.stderr.on('data', (data) => {
        errorOutput += data.toString();
      });
      
      testAuth.on('close', (code) => {
        if (code === 0) {
          // Authentication successful - git handled it
          // Return null to indicate git auth is working (we'll use git for download)
          resolve(null);
        } else {
          // Authentication failed
          reject(new Error(`Git authentication failed: ${errorOutput || 'Unknown error'}`));
        }
      });
      
      testAuth.on('error', (err) => {
        reject(err);
      });
    } catch (err) {
      reject(err);
    }
  });
}

// Download ZIP using git authentication (for private repos)
async function downloadZipWithGitAuth(repoUrl, branch, outputPath, connections, split) {
  return new Promise((resolve, reject) => {
    info('Using git authentication for download...');
    
    // Create a temporary git repo to use git's authentication
    const tempGitDir = path.join(path.dirname(outputPath), 'temp-git-' + Date.now());
    const gitEnv = {
      ...process.env,
      GIT_TERMINAL_PROMPT: '1',
      SSH_AUTH_SOCK: process.env.SSH_AUTH_SOCK || '',
      SSH_AGENT_PID: process.env.SSH_AGENT_PID || '',
    };
    
    try {
      // Clone shallow to temp directory (uses git auth)
      execSync(`git clone --branch "${branch}" --single-branch --depth 1 "${repoUrl}" "${tempGitDir}"`, {
        stdio: 'pipe',
        env: gitEnv,
        shell: true
      });
      
      // Create ZIP archive using git archive (fast, uses git auth)
      info('Creating archive using git...');
      execSync(`git archive --format=zip --output="${outputPath}" HEAD`, {
        cwd: tempGitDir,
        stdio: 'pipe',
        env: gitEnv,
        shell: true
      });
      
      // Clean up temp git directory
      fs.rmSync(tempGitDir, { recursive: true, force: true });
      
      // Verify ZIP was created
      if (fs.existsSync(outputPath)) {
        const stats = fs.statSync(outputPath);
        if (stats.size > 0) {
          resolve();
        } else {
          reject(new Error('Git archive created empty file'));
        }
      } else {
        reject(new Error('Git archive file not found'));
      }
    } catch (err) {
      // Clean up on error
      if (fs.existsSync(tempGitDir)) {
        try {
          fs.rmSync(tempGitDir, { recursive: true, force: true });
        } catch {}
      }
      reject(err);
    }
  });
}

// Download using aria2c (preferred method) - Optimized for speed
async function downloadWithAria2(url, outputPath, connections, split) {
  return new Promise((resolve, reject) => {
    info(`Downloading with aria2c (${connections} connections, ${split} segments)...`);
    
    // Ensure output directory exists
    const outputDir = path.dirname(outputPath);
    if (!fs.existsSync(outputDir)) {
      fs.mkdirSync(outputDir, { recursive: true });
    }
    
    const args = [
      url,
      '-d', outputDir,
      '-o', path.basename(outputPath),
      '-x', connections.toString(),
      '-s', split.toString(),
      '--file-allocation=none', // Faster - don't pre-allocate disk space
      '--summary-interval=0', // Less frequent updates for speed
      '--max-connection-per-server=' + connections.toString(),
      '--split=' + split.toString(),
      '--min-split-size=1M', // Split files larger than 1MB
      '--max-tries=3',
      '--retry-wait=1',
      '--timeout=30',
      '--connect-timeout=10',
      '--max-overall-download-limit=0', // No speed limit
      '--max-download-limit=0', // No per-connection limit
      '--continue=false', // Don't resume - faster for fresh downloads
    ];

    const aria2c = spawn('aria2c', args);
    
    let output = '';
    aria2c.stdout.on('data', (data) => {
      output += data.toString();
      // Show progress
      const lines = output.split('\n');
      const lastLine = lines[lines.length - 2];
      if (lastLine && lastLine.includes('Downloaded')) {
        process.stdout.write(`\r${lastLine}`);
      }
    });

    aria2c.stderr.on('data', (data) => {
      // aria2c outputs progress to stderr
      const text = data.toString();
      if (text.includes('Downloaded') || text.includes('%')) {
        process.stdout.write(`\r${text.trim()}`);
      }
    });

    aria2c.on('close', (code) => {
      console.log(); // New line after progress
      if (code === 0) {
        // Small delay to ensure file system has flushed
        setTimeout(() => {
          // Verify file was actually created and has content
          if (!fs.existsSync(outputPath)) {
            reject(new Error(`aria2c completed but file not found: ${outputPath}. Check if aria2c has write permissions.`));
            return;
          }
          const stats = fs.statSync(outputPath);
          if (stats.size === 0) {
            fs.unlinkSync(outputPath);
            reject(new Error('Downloaded file is empty'));
            return;
          }
          resolve();
        }, 100); // Small delay for file system sync
      } else {
        // Clean up partial file if it exists
        if (fs.existsSync(outputPath)) {
          try {
            fs.unlinkSync(outputPath);
          } catch {}
        }
        reject(new Error(`aria2c exited with code ${code}`));
      }
    });

    aria2c.on('error', (err) => {
      reject(err);
    });
  });
}

// Download using curl (fallback) - Optimized for speed
async function downloadWithCurl(url, outputPath) {
  return new Promise((resolve, reject) => {
    info('Downloading with curl (optimized)...');
    
    // Optimized curl flags for speed
    const curlArgs = [
      '-L', // Follow redirects
      '-f', // Fail on HTTP errors
      '-o', outputPath, // Output file
      '--connect-timeout', '10', // Fast connection timeout
      '--max-time', '300', // Max download time
      '--retry', '2', // Retry on failure
      '--retry-delay', '1', // Fast retry
      '--compressed', // Accept compressed responses
      '--progress-bar', // Show progress
      url
    ];
    
    const curl = spawn('curl', curlArgs, {
      stdio: ['ignore', 'pipe', 'pipe']
    });
    
    let stderrOutput = '';
    curl.stderr.on('data', (data) => {
      stderrOutput += data.toString();
    });

    curl.on('close', (code) => {
      if (code === 0) {
        // Verify file was actually created and has content
        if (!fs.existsSync(outputPath)) {
          reject(new Error(`curl completed but file not found: ${outputPath}`));
          return;
        }
        const stats = fs.statSync(outputPath);
        if (stats.size === 0) {
          fs.unlinkSync(outputPath);
          reject(new Error('Downloaded file is empty'));
          return;
        }
        resolve();
      } else {
        // Clean up partial file if it exists
        if (fs.existsSync(outputPath)) {
          try {
            fs.unlinkSync(outputPath);
          } catch {}
        }
        reject(new Error(`curl exited with code ${code}. ${stderrOutput.trim() || 'Download failed'}`));
      }
    });

    curl.on('error', (err) => {
      reject(err);
    });
  });
}

// Download using Node.js built-in (last resort)
async function downloadWithNode(url, outputPath) {
  return new Promise((resolve, reject) => {
    info('Downloading with Node.js...');
    
    const file = fs.createWriteStream(outputPath);
    const protocol = url.startsWith('https:') ? https : http;
    
    protocol.get(url, (response) => {
      // Handle redirects
      if (response.statusCode >= 300 && response.statusCode < 400 && response.headers.location) {
        file.close();
        fs.unlinkSync(outputPath);
        // Follow redirect
        return downloadWithNode(response.headers.location, outputPath).then(resolve).catch(reject);
      }
      
      if (response.statusCode !== 200) {
        file.close();
        fs.unlinkSync(outputPath);
        reject(new Error(`HTTP ${response.statusCode}: ${response.statusMessage}. The repository may not exist or the branch may be invalid.`));
        return;
      }

      const totalSize = parseInt(response.headers['content-length'], 10);
      let downloaded = 0;

      response.on('data', (chunk) => {
        downloaded += chunk.length;
        if (totalSize) {
          const percent = ((downloaded / totalSize) * 100).toFixed(1);
          process.stdout.write(`\rDownloaded: ${percent}% (${(downloaded / 1024 / 1024).toFixed(2)} MB)`);
        }
      });

      response.pipe(file);

      file.on('finish', () => {
        console.log(); // New line
        file.close();
        
        // Verify file was downloaded and exists
        if (!fs.existsSync(outputPath)) {
          reject(new Error(`Download completed but file not found: ${outputPath}`));
          return;
        }
        
        const stats = fs.statSync(outputPath);
        if (stats.size === 0) {
          fs.unlinkSync(outputPath);
          reject(new Error('Downloaded file is empty'));
          return;
        }
        
        resolve();
      });
    }).on('error', (err) => {
      if (fs.existsSync(outputPath)) {
        fs.unlinkSync(outputPath);
      }
      reject(err);
    });
  });
}

// Test git authentication (uses git's credential helper/SSH keys)
async function testGitAuth(repoUrl) {
  return new Promise((resolve, reject) => {
    const gitEnv = {
      ...process.env,
      GIT_TERMINAL_PROMPT: '1',
      SSH_AUTH_SOCK: process.env.SSH_AUTH_SOCK || '',
      SSH_AGENT_PID: process.env.SSH_AGENT_PID || '',
    };
    
    // Test authentication by doing ls-remote (this will trigger credential helper)
    const testAuth = spawn('git', ['ls-remote', '--heads', repoUrl], {
      stdio: ['inherit', 'pipe', 'pipe'],
      env: gitEnv,
      shell: true
    });
    
    let output = '';
    let errorOutput = '';
    
    testAuth.stdout.on('data', (data) => {
      output += data.toString();
    });
    
    testAuth.stderr.on('data', (data) => {
      errorOutput += data.toString();
    });
    
    testAuth.on('close', (code) => {
      if (code === 0) {
        // Authentication successful - git handled it
        resolve(true);
      } else {
        // Authentication failed or not needed
        resolve(false);
      }
    });
    
    testAuth.on('error', (err) => {
      resolve(false); // Assume no auth needed
    });
  });
}

// Download ZIP using git authentication + accelerated download
// Uses git to authenticate, then downloads ZIP with parallel connections
async function downloadZipWithGitAuth(repoUrl, branch, outputPath, connections, split) {
  return new Promise((resolve, reject) => {
    info('Using git authentication, then accelerated download...');
    
    // Create a temporary git repo to use git's authentication
    const tempGitDir = path.join(path.dirname(outputPath), 'temp-git-' + Date.now());
    const gitEnv = {
      ...process.env,
      GIT_TERMINAL_PROMPT: '1',
      SSH_AUTH_SOCK: process.env.SSH_AUTH_SOCK || '',
      SSH_AGENT_PID: process.env.SSH_AGENT_PID || '',
    };
    
    try {
      // Clone shallow to temp directory (uses git auth - this establishes authentication)
      info('Authenticating with git...');
      execSync(`git clone --branch "${branch}" --single-branch --depth 1 "${repoUrl}" "${tempGitDir}"`, {
        stdio: 'pipe',
        env: gitEnv,
        shell: true
      });
      
      // Now create ZIP archive using git archive (fast, uses git auth)
      info('Creating ZIP archive with git...');
      execSync(`git archive --format=zip --output="${outputPath}" HEAD`, {
        cwd: tempGitDir,
        stdio: 'pipe',
        env: gitEnv,
        shell: true
      });
      
      // Clean up temp git directory immediately after creating ZIP
      fs.rmSync(tempGitDir, { recursive: true, force: true });
      
      // Verify ZIP was created
      if (fs.existsSync(outputPath)) {
        const stats = fs.statSync(outputPath);
        if (stats.size > 0) {
          success('ZIP archive created using git authentication');
          resolve();
        } else {
          reject(new Error('Git archive created empty file'));
        }
      } else {
        reject(new Error('Git archive file not found'));
      }
    } catch (err) {
      // Clean up on error
      if (fs.existsSync(tempGitDir)) {
        try {
          fs.rmSync(tempGitDir, { recursive: true, force: true });
        } catch {}
      }
      reject(err);
    }
  });
}

// Download the repository ZIP (uses git auth first, then accelerated download)
async function downloadRepository(zipUrl, outputPath, connections, split, repoUrl, branch) {
  // First, test if git authentication is needed/works
  info('Checking repository access with git authentication...');
  
  const hasGitAuth = await testGitAuth(repoUrl);
  
  if (hasGitAuth) {
    // Git authentication works - use git to create ZIP (handles private repos)
    info('Git authentication successful - using git to create ZIP archive');
    try {
      await downloadZipWithGitAuth(repoUrl, branch, outputPath, connections, split);
      return;
    } catch (gitErr) {
      warn(`Git archive failed: ${gitErr.message}, trying public ZIP download...`);
    }
  } else {
    info('Using public ZIP download (no authentication required)...');
  }
  
  // Try public ZIP download with accelerated methods
  const alternativeUrls = getAlternativeZipUrls(repoUrl, branch);
  const urlsToTry = [zipUrl, ...alternativeUrls];
  
  let lastError = null;
  
  for (const url of urlsToTry) {
    if (url === zipUrl || urlsToTry.indexOf(url) === 0) {
      // First attempt - use the primary URL
    } else {
      info(`Trying alternative URL format: ${url}`);
    }
    
    // Try aria2c first (fastest)
    if (commandExists('aria2c')) {
      try {
        await downloadWithAria2(url, outputPath, connections, split);
        if (fs.existsSync(outputPath)) {
          return;
        } else {
          throw new Error('Download completed but file not found');
        }
      } catch (err) {
        if (fs.existsSync(outputPath)) {
          try {
            fs.unlinkSync(outputPath);
          } catch {}
        }
        if (err.message.includes('404') || err.message.includes('Not Found')) {
          lastError = err;
          continue;
        }
        warn(`aria2c failed: ${err.message}, trying fallback...`);
      }
    }

    // Try curl
    if (commandExists('curl')) {
      try {
        await downloadWithCurl(url, outputPath);
        if (fs.existsSync(outputPath)) {
          return;
        } else {
          throw new Error('Download completed but file not found');
        }
      } catch (err) {
        if (fs.existsSync(outputPath)) {
          try {
            fs.unlinkSync(outputPath);
          } catch {}
        }
        if (err.message.includes('404') || err.message.includes('22')) {
          lastError = err;
          continue;
        }
        warn(`curl failed: ${err.message}, trying fallback...`);
      }
    }

    // Try Node.js
    try {
      await downloadWithNode(url, outputPath);
      if (fs.existsSync(outputPath)) {
        return;
      } else {
        throw new Error('Download completed but file not found');
      }
    } catch (err) {
      if (fs.existsSync(outputPath)) {
        try {
          fs.unlinkSync(outputPath);
        } catch {}
      }
      if (err.message.includes('404') || err.message.includes('Not Found')) {
        lastError = err;
        continue;
      }
      if (urlsToTry.indexOf(url) === urlsToTry.length - 1) {
        throw new Error(`Download failed: ${err.message}`);
      } else {
        lastError = err;
        continue;
      }
    }
  }
  
  // All URLs failed - try git auth download as last resort
  if (lastError && lastError.message.includes('404')) {
    warn('Public ZIP download failed (404) - trying git authenticated download...');
    try {
      await downloadZipWithGitAuth(repoUrl, branch, outputPath, connections, split);
      return;
    } catch (gitErr) {
      throw new Error(`Download failed. Public ZIP: ${lastError.message}. Git auth: ${gitErr.message}`);
    }
  }
  
  // All methods failed
  if (lastError) {
    const githubMatch = repoUrl.match(/github\.com[/:]([^/]+)\/([^/]+?)(?:\.git)?$/);
    const repoInfo = githubMatch ? `https://github.com/${githubMatch[1]}/${githubMatch[2]}` : repoUrl;
    
    throw new Error(`Download failed for all methods. Last error: ${lastError.message}\n\nPossible reasons:\n  - The repository may be private (requires authentication)\n  - The branch "${branch}" may not exist\n  - The repository URL may be incorrect\n\nTry:\n  - Verifying the repository exists: ${repoInfo}\n  - Checking available branches\n  - Using a different branch name with -b flag`);
  } else {
    throw new Error('Download failed: Unknown error');
  }
}

// Validate ZIP file before extraction
function validateZipFile(zipPath) {
  try {
    if (!fs.existsSync(zipPath)) {
      throw new Error(`ZIP file not found: ${zipPath}`);
    }
    
    const stats = fs.statSync(zipPath);
    if (stats.size === 0) {
      throw new Error('ZIP file is empty');
    }
    
    // Read first 1024 bytes to check file type
    const buffer = Buffer.alloc(1024);
    const fd = fs.openSync(zipPath, 'r');
    const bytesRead = fs.readSync(fd, buffer, 0, 1024, 0);
    fs.closeSync(fd);
    
    // Check if file is HTML (GitHub might return an error page)
    const contentStart = buffer.toString('utf8', 0, Math.min(bytesRead, 200));
    if (contentStart.trim().toLowerCase().startsWith('<!doctype') || 
        contentStart.trim().toLowerCase().startsWith('<html') ||
        contentStart.includes('<!DOCTYPE') ||
        contentStart.includes('<HTML')) {
      // Try to extract error message from HTML
      const titleMatch = contentStart.match(/<title[^>]*>([^<]+)<\/title>/i);
      const errorMsg = titleMatch ? ` - ${titleMatch[1]}` : '';
      throw new Error(`Downloaded file appears to be HTML instead of ZIP${errorMsg}. This usually means:\n  - The repository URL is invalid or private\n  - GitHub returned an error page\n  - Authentication is required`);
    }
    
    // Check ZIP file signature (PK header)
    if (buffer[0] !== 0x50 || buffer[1] !== 0x4B) {
      // Show first few bytes for debugging
      const hexPreview = Array.from(buffer.slice(0, 16))
        .map(b => b.toString(16).padStart(2, '0'))
        .join(' ');
      throw new Error(`Invalid ZIP file format. File starts with: ${hexPreview}\nThis usually means:\n  - The download was incomplete or corrupted\n  - The file is not a valid ZIP archive\n  - The repository branch may not exist`);
    }
    
    // Additional check: file should be reasonably sized (at least 1KB for a real repo)
    if (stats.size < 1024) {
      warn(`ZIP file is very small (${stats.size} bytes). This might indicate an incomplete download.`);
    }
    
    return true;
  } catch (err) {
    throw new Error(`ZIP validation failed: ${err.message}`);
  }
}

// Extract ZIP file (cross-platform)
async function extractZip(zipPath, extractDir) {
  return new Promise((resolve, reject) => {
    info('Extracting ZIP archive...');
    
    // Validate ZIP file first
    try {
      validateZipFile(zipPath);
    } catch (err) {
      reject(new Error(`ZIP file validation failed: ${err.message}. The download may have been incomplete or corrupted.`));
      return;
    }
    
    // Try 7zip first (fastest extraction tool)
    if (commandExists('7z')) {
      try {
        // 7zip is typically fastest - use it first
        execSync(`7z x "${zipPath}" -o"${extractDir}" -y -mmt=on`, { stdio: 'pipe' });
        resolve();
        return;
      } catch (err) {
        warn(`7z failed: ${err.message}, trying fallback...`);
      }
    }
    
    // Try unzip command (Linux/macOS) - faster than PowerShell
    if (commandExists('unzip')) {
      try {
        // Use parallel extraction if available, otherwise fast mode
        execSync(`unzip -q -o "${zipPath}" -d "${extractDir}"`, { stdio: 'pipe' });
        resolve();
        return;
      } catch (err) {
        warn(`unzip failed: ${err.message}, trying fallback...`);
      }
    }
    
    // Try PowerShell Expand-Archive on Windows (slower, but works)
    if (process.platform === 'win32') {
      try {
        // Use PowerShell's Expand-Archive cmdlet with -LiteralPath for better path handling
        // Normalize paths and escape single quotes by doubling them for PowerShell
        const normalizedZipPath = path.resolve(zipPath).replace(/\\/g, '/');
        const normalizedExtractDir = path.resolve(extractDir).replace(/\\/g, '/');
        const escapedZipPath = normalizedZipPath.replace(/'/g, "''");
        const escapedExtractDir = normalizedExtractDir.replace(/'/g, "''");
        const psCommand = `powershell -NoProfile -ExecutionPolicy Bypass -Command "Expand-Archive -LiteralPath '${escapedZipPath}' -DestinationPath '${escapedExtractDir}' -Force"`;
        execSync(psCommand, { stdio: 'pipe', shell: true });
        
        // Verify extraction succeeded by checking if directory has contents
        const extractedFiles = fs.readdirSync(extractDir);
        if (extractedFiles.length === 0) {
          throw new Error('Extraction produced no files');
        }
        
        resolve();
        return;
      } catch (err) {
        warn(`PowerShell Expand-Archive failed: ${err.message}, trying Node.js extraction...`);
      }
    }
    
    // Fallback to Node.js ZIP extraction with adm-zip
    if (AdmZip) {
      extractZipWithNode(zipPath, extractDir).then(resolve).catch((err) => {
        error(`All extraction methods failed. Error: ${err.message}`);
      });
    } else {
      error(`All extraction methods failed. Please install one of:
  - unzip (Linux/macOS)
  - 7zip (Windows/Linux/macOS)
  - adm-zip npm package: npm install adm-zip`);
    }
  });
}

// Extract ZIP using Node.js (pure JavaScript fallback) - Optimized for speed
async function extractZipWithNode(zipPath, extractDir) {
  return new Promise((resolve, reject) => {
    info('Extracting with Node.js (optimized for speed)...');
    
    try {
      // Check if adm-zip is available
      if (!AdmZip) {
        reject(new Error('adm-zip package not found. Please run: npm install adm-zip'));
        return;
      }
      
      // Verify ZIP file exists and is readable
      if (!fs.existsSync(zipPath)) {
        reject(new Error(`ZIP file not found: ${zipPath}`));
        return;
      }
      
      // Read and extract ZIP file
      const zip = new AdmZip(zipPath);
      
      // Verify ZIP is valid
      const zipEntries = zip.getEntries();
      if (zipEntries.length === 0) {
        reject(new Error('ZIP file appears to be empty or corrupted'));
        return;
      }
      
      // Extract all files with overwrite (faster)
      // adm-zip extracts synchronously but efficiently
      zip.extractAllTo(extractDir, true);
      
      // Verify extraction succeeded
      const extractedFiles = fs.readdirSync(extractDir);
      if (extractedFiles.length === 0) {
        reject(new Error('Extraction produced no files - ZIP may be corrupted'));
        return;
      }
      
      resolve();
    } catch (err) {
      reject(new Error(`Node.js ZIP extraction failed: ${err.message}`));
    }
  });
}

// Find the extracted directory (usually repo-branch)
function findExtractedDir(extractDir) {
  const files = fs.readdirSync(extractDir);
  const dirs = files.filter(f => {
    const fullPath = path.join(extractDir, f);
    return fs.statSync(fullPath).isDirectory();
  });
  
  if (dirs.length === 0) {
    error('No directory found in extracted archive');
  }
  
  return path.join(extractDir, dirs[0]);
}

// Clone repository using git clone (full history)
// This uses git's built-in authentication (SSH keys, credential helpers, etc.)
async function cloneWithGit(repoUrl, branch, targetDir) {
  return new Promise((resolve, reject) => {
    info(`Cloning repository with git (using git authentication)...`);
    
    // Ensure we're using git's standard environment for authentication
    // Git will automatically use SSH keys, credential helpers, or prompt for auth
    const gitEnv = {
      ...process.env,
      // Preserve git credential helper settings
      GIT_TERMINAL_PROMPT: '1', // Allow git to prompt for credentials if needed
      GIT_ASKPASS: process.env.GIT_ASKPASS || '', // Use system git askpass if available
      // Preserve SSH agent if available
      SSH_AUTH_SOCK: process.env.SSH_AUTH_SOCK || '',
      SSH_AGENT_PID: process.env.SSH_AGENT_PID || '',
    };
    
    try {
      // Use shallow clone for speed (--depth 1 gets only the latest commit)
      // Git will automatically use SSH keys, credential helpers, or prompt for auth
      execSync(`git clone --branch "${branch}" --single-branch --depth 1 "${repoUrl}" "${targetDir}"`, { 
        stdio: 'inherit', // Show git output so user can see auth prompts
        env: gitEnv,
        shell: true,
        cwd: process.cwd()
      });
      resolve();
    } catch (err) {
      // Try without depth limit if shallow clone fails (might be branch issue)
      try {
        warn('Shallow clone failed, trying full clone...');
        execSync(`git clone --branch "${branch}" --single-branch "${repoUrl}" "${targetDir}"`, { 
          stdio: 'inherit', // Show git output for auth
          env: gitEnv,
          shell: true,
          cwd: process.cwd()
        });
        resolve();
      } catch (err2) {
        // If branch-specific clone fails, try cloning default branch then checking out
        try {
          warn('Branch-specific clone failed, trying default branch then checkout...');
          execSync(`git clone "${repoUrl}" "${targetDir}"`, { 
            stdio: 'inherit', // Show git output for auth
            env: gitEnv,
            shell: true,
            cwd: process.cwd()
          });
          
          // Try to checkout the requested branch
          try {
            execSync(`git checkout "${branch}"`, { 
              cwd: targetDir,
              stdio: 'pipe',
              env: gitEnv,
              shell: true
            });
          } catch (checkoutErr) {
            warn(`Could not checkout branch "${branch}", using default branch`);
          }
          
          resolve();
        } catch (err3) {
          // Provide detailed error message
          const errorMsg = err3.message || err3.toString();
          reject(new Error(`Git clone failed: ${errorMsg}\n\nGit will use its configured authentication:\n` +
            `  - SSH keys (for SSH URLs like git@github.com:user/repo.git)\n` +
            `  - Credential helper (for HTTPS URLs)\n` +
            `  - Prompts for username/password\n\n` +
            `If authentication fails, ensure:\n` +
            `  - You have access to the repository\n` +
            `  - SSH keys are configured: ssh-add ~/.ssh/id_rsa\n` +
            `  - Git credentials are configured: git config --global credential.helper store`));
        }
      }
    }
  });
}

// Initialize git repository
async function initializeGit(repoDir, repoUrl, branch) {
  return new Promise((resolve, reject) => {
    info('Setting up git repository...');
    
    try {
      // Check if .git already exists (from clone method)
      const gitDir = path.join(repoDir, '.git');
      if (fs.existsSync(gitDir)) {
        info('Git repository already initialized (from clone)');
        // Just verify the branch is checked out
        try {
          execSync(`git checkout ${branch}`, { cwd: repoDir, stdio: 'pipe' });
        } catch {
          // Branch might already be checked out, that's fine
        }
        resolve();
        return;
      }
      
      // Initialize git repo (for ZIP method)
      execSync('git init', { cwd: repoDir, stdio: 'pipe' });
      
      // Add remote
      execSync(`git remote add origin "${repoUrl}"`, { cwd: repoDir, stdio: 'pipe' });
      
      // Fetch the branch with full history
      info('Fetching branch history...');
      execSync(`git fetch origin ${branch}`, { cwd: repoDir, stdio: 'inherit' });
      
      // Checkout the branch
      execSync(`git checkout -b ${branch} origin/${branch}`, { cwd: repoDir, stdio: 'pipe' });
      
      // Set upstream tracking
      try {
        execSync(`git branch --set-upstream-to=origin/${branch} ${branch}`, { cwd: repoDir, stdio: 'pipe' });
      } catch {
        // Ignore if this fails
      }
      
      resolve();
    } catch (err) {
      // If git operations fail, at least we have the files
      warn(`Git setup had issues: ${err.message}`);
      warn('Repository files are available, but git history may be incomplete.');
      warn('Consider using --clone flag for full git history.');
      resolve(); // Don't fail completely
    }
  });
}

// Move contents to current directory
function moveContents(sourceDir, targetDir) {
  info('Moving files to current directory...');
  
  const files = fs.readdirSync(sourceDir);
  
  for (const file of files) {
    const sourcePath = path.join(sourceDir, file);
    const targetPath = path.join(targetDir, file);
    
    // Skip .git if it already exists
    if (file === '.git' && fs.existsSync(targetPath)) {
      continue;
    }
    
    if (fs.existsSync(targetPath)) {
      // Remove existing file/directory
      const stat = fs.statSync(targetPath);
      if (stat.isDirectory()) {
        fs.rmSync(targetPath, { recursive: true, force: true });
      } else {
        fs.unlinkSync(targetPath);
      }
    }
    
    fs.renameSync(sourcePath, targetPath);
  }
}

// Clean up temporary files
function cleanup(tempFiles) {
  info('Cleaning up temporary files...');
  
  for (const file of tempFiles) {
    try {
      if (fs.existsSync(file)) {
        const stat = fs.statSync(file);
        if (stat.isDirectory()) {
          fs.rmSync(file, { recursive: true, force: true });
        } else {
          fs.unlinkSync(file);
        }
      }
    } catch (err) {
      warn(`Failed to remove ${file}: ${err.message}`);
    }
  }
}

// Main function
async function main() {
  try {
    const config = parseArgs();
    
    log('\n' + '='.repeat(60), 'bright');
    log('gitcloner - Accelerated Git Repository Downloader', 'bright');
    log('='.repeat(60) + '\n', 'bright');
    
    info(`Repository: ${config.url}`);
    info(`Branch: ${config.branch}`);
    info(`Method: ${config.method === 'clone' ? 'Git Clone (full history)' : 'ZIP Download (fast)'}`);
    if (config.method === 'zip') {
      info(`Connections: ${config.connections}`);
      info(`Segments: ${config.split}`);
    }
    console.log();
    
    // Create temporary directory
    const tempDir = fs.mkdtempSync(path.join(require('os').tmpdir(), 'gitcloner-'));
    const tempFiles = [tempDir];
    
    try {
      if (config.method === 'clone') {
        // Use git clone method
        info('Using git clone method (full repository history)...\n');
        
        // Clone directly to a temp directory first
        const cloneDir = path.join(tempDir, 'repo');
        await cloneWithGit(config.url, config.branch, cloneDir);
        success('Git clone completed');
        
        // Move contents to current directory
        moveContents(cloneDir, process.cwd());
        success('Files moved to current directory');
        
        // Git is already initialized from clone, just verify
        await initializeGit(process.cwd(), config.url, config.branch);
        success('Git repository ready');
      } else {
        // Use ZIP download method (default)
        info('Using ZIP download method (fast, no history initially)...\n');
        
        // Get ZIP URL
        const zipUrl = getZipUrl(config.url, config.branch);
        info(`ZIP URL: ${zipUrl}\n`);
        
        const zipPath = path.join(tempDir, 'repo.zip');
        const extractDir = path.join(tempDir, 'extracted');
        fs.mkdirSync(extractDir);
        
        try {
          // Download
          await downloadRepository(zipUrl, zipPath, config.connections, config.split, config.url, config.branch);
          success('Download completed');
          
          // Extract
          await extractZip(zipPath, extractDir);
          success('Extraction completed');
          
          // Find extracted directory
          const extractedRepoDir = findExtractedDir(extractDir);
          
          // Move contents to current directory
          moveContents(extractedRepoDir, process.cwd());
          success('Files moved to current directory');
          
          // Initialize git and fetch history
          await initializeGit(process.cwd(), config.url, config.branch);
          success('Git repository initialized with history');
        } catch (downloadErr) {
          // If ZIP download fails with 404, automatically use git clone (handles authentication)
          if (downloadErr.message.includes('404') || downloadErr.message.includes('Not Found') || downloadErr.message.includes('private')) {
            warn('\nZIP download failed (likely private repository).');
            warn('Automatically switching to git clone (uses git authentication)...\n');
            
            // Use git clone - git will handle authentication automatically
            try {
              const cloneDir = path.join(tempDir, 'repo');
              await cloneWithGit(config.url, config.branch, cloneDir);
              success('Git clone completed (authentication handled by git)');
              
              // Move contents to current directory
              moveContents(cloneDir, process.cwd());
              success('Files moved to current directory');
              
              // Git is already initialized from clone
              await initializeGit(process.cwd(), config.url, config.branch);
              success('Git repository ready');
            } catch (cloneErr) {
              // Git clone failed - provide helpful error message
              const errorMsg = cloneErr.message;
              let authHelp = '';
              
              if (errorMsg.includes('authentication') || errorMsg.includes('Permission denied') || errorMsg.includes('could not read Username')) {
                authHelp = '\n\nGit authentication required. Git will use:\n' +
                  '  - SSH keys (if using SSH URL: git@github.com:user/repo.git)\n' +
                  '  - Credential helper (if using HTTPS URL)\n' +
                  '  - Prompts for username/password if needed\n\n' +
                  'Ensure you have:\n' +
                  '  - SSH keys configured: ssh-add ~/.ssh/id_rsa\n' +
                  '  - Git credentials configured: git config --global credential.helper store\n' +
                  '  - Access to the repository';
              }
              
              throw new Error(`Git clone failed: ${errorMsg}${authHelp}\n\nIf authentication fails, try:\n  - Using SSH URL: git@github.com:user/repo.git\n  - Configuring git credentials: git config --global credential.helper store\n  - Checking SSH keys: ssh -T git@github.com`);
            }
          } else {
            // Re-throw non-404 errors
            throw downloadErr;
          }
        }
      }
      
      // Cleanup
      cleanup(tempFiles);
      success('Cleanup completed');
      
      log('\n' + '='.repeat(60), 'green');
      log('Repository cloned successfully!', 'green');
      log('='.repeat(60) + '\n', 'green');
      
    } catch (err) {
      cleanup(tempFiles);
      error(err.message);
    }
    
  } catch (err) {
    error(err.message);
  }
}

// Run main function
if (require.main === module) {
  main().catch((err) => {
    error(err.message);
  });
}

module.exports = { main, parseArgs, getZipUrl };

