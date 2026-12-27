# Builds projectM as one static library, from a copy with the changes below.
cmake_minimum_required(VERSION 3.21)
# projectM takes its version from the first project.
project(milkdrop VERSION 4.1.8 LANGUAGES C CXX)

set(SOURCE "${CMAKE_CURRENT_SOURCE_DIR}/../third_party/projectm")
set(COPY "${CMAKE_CURRENT_BINARY_DIR}/source")
file(COPY "${SOURCE}/" DESTINATION "${COPY}"
    PATTERN ".git" EXCLUDE
    REGEX "^${SOURCE}/(\\.github|docs|tests|background\\.png)(/|$)" EXCLUDE)

# Replaces a text of the copy, and stops when a new projectM does not have it exactly once. The
# license wants each changed file to say so.
function(change FILE DAY WHY BEFORE AFTER)
    file(READ "${COPY}/${FILE}" CONTENT)
    string(FIND "${CONTENT}" "${BEFORE}" FIRST)
    string(FIND "${CONTENT}" "${BEFORE}" LAST REVERSE)
    if(FIRST EQUAL -1 OR NOT FIRST EQUAL LAST)
        message(FATAL_ERROR "projectM changed ${FILE}. Look again at this change: ${WHY}")
    endif()
    string(REPLACE "${BEFORE}" "${AFTER}" CONTENT "${CONTENT}")
    file(WRITE "${COPY}/${FILE}" "// Changed by YTMusicFS on ${DAY}: ${WHY}\n${CONTENT}")
endfunction()

set(MAIN src/libprojectM/ProjectM.cpp)
change(${MAIN} 2026-12-26 "It draws into the framebuffer that the program chose."
    "    // Update FPS and other timer values.\n"
    "    GLint target{};\n    glGetIntegerv(GL_DRAW_FRAMEBUFFER_BINDING, &target);\n\n    // Update FPS and other timer values.\n")
change(${MAIN} 2026-12-26 "The same."
    "    glBindFramebuffer(GL_DRAW_FRAMEBUFFER, 0);\n"
    "    glBindFramebuffer(GL_DRAW_FRAMEBUFFER, target);\n")

# Presets draw over their last picture, and windows change their size while someone looks.
set(FRAMEBUFFER src/libprojectM/Renderer/Framebuffer.cpp)
set(KEEPS "A picture with another size begins with the last one, not with a black one.")
change(${FRAMEBUFFER} 2026-12-26 "${KEEPS}"
    "    m_width = width;\n    m_height = height;\n"
    "    const int oldWidth = m_width;\n    const int oldHeight = m_height;\n    m_width = width;\n    m_height = height;\n")
change(${FRAMEBUFFER} 2026-12-26 "The same."
    "        Bind(attachments.first);\n        for (auto& texture : attachments.second)\n"
    "        Bind(attachments.first);
        const auto color = attachments.second.find(GL_COLOR_ATTACHMENT0);
        const auto old = color == attachments.second.end() ? nullptr : color->second->Texture();
        for (auto& texture : attachments.second)\n")
change(${FRAMEBUFFER} 2026-12-26 "The same."
    "texture.second->Texture()->TextureID(), 0);\n        }\n"
    "texture.second->Texture()->TextureID(), 0);
        }
        if (old && old->TextureID() != 0 && oldWidth > 0 && oldHeight > 0)
        {
            GLuint from{};
            glGenFramebuffers(1, &from);
            glBindFramebuffer(GL_READ_FRAMEBUFFER, from);
            glFramebufferTexture2D(GL_READ_FRAMEBUFFER, GL_COLOR_ATTACHMENT0, GL_TEXTURE_2D, old->TextureID(), 0);
            glBlitFramebuffer(0, 0, oldWidth, oldHeight, 0, 0, width, height, GL_COLOR_BUFFER_BIT, GL_LINEAR);
            glBindFramebuffer(GL_READ_FRAMEBUFFER, 0);
            glDeleteFramebuffers(1, &from);
        }\n")

# They come with the sources that these programs make. Another version of them makes others.
set(CMAKE_DISABLE_FIND_PACKAGE_FLEX TRUE)
set(CMAKE_DISABLE_FIND_PACKAGE_BISON TRUE)
set(CMAKE_DISABLE_FIND_PACKAGE_Git TRUE)
set(BUILD_SHARED_LIBS OFF CACHE BOOL "" FORCE)
set(BUILD_TESTING OFF CACHE BOOL "" FORCE)
set(ENABLE_DEBUG_POSTFIX OFF CACHE BOOL "" FORCE)
set(ENABLE_INSTALL OFF CACHE BOOL "" FORCE)
set(ENABLE_PLAYLIST OFF CACHE BOOL "" FORCE)
set(ENABLE_SYSTEM_PROJECTM_EVAL OFF CACHE BOOL "" FORCE)
add_subdirectory("${COPY}" projectm)
# Presets divide by zero and take roots of negative numbers, and projectM makes a 0 of them. With
# this optimization the compiler drops those checks.
target_compile_options(projectM_eval PRIVATE -fno-finite-math-only)
set_target_properties(projectM PROPERTIES ARCHIVE_OUTPUT_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}")
